// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/test"

	"github.com/stretchr/testify/require"
)

func TestQualificationPriorityStorage(t *testing.T) {
	if os.Getenv("QUAL_CORPUS") == "" {
		t.Skip("opt-in priority benchmark")
	}
	priority := os.Getenv("QUAL_PRIORITY") == "true"
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionForegroundPriority, priority)()
	data, err := os.ReadFile(os.Getenv("QUAL_CORPUS"))
	require.NoError(t, err)
	slots, err := strconv.Atoi(os.Getenv("QUAL_SLOTS"))
	require.NoError(t, err)
	policy := setting.ArtifactCompressionPolicy(os.Getenv("QUAL_POLICY"))
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionConcurrency, max(1, slots))()
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionTempBudget, int64(512*1024*1024))()
	st := newTestLocalStorage(t)
	art := &actions_model.ActionArtifact{StoragePath: "foreground", FileSize: int64(len(data)), FileCompressedSize: int64(len(data))}
	_, err = st.Save(art.StoragePath, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	result, err := CompressArtifactIfBeneficial(t.Context(), st, art, setting.ArtifactCompressionBalanced)
	require.NoError(t, err)
	require.True(t, result.Compressed)
	art.StoragePath = result.NewPath
	art.StorageEncoding = result.Encoding
	for i := range 8 {
		_, err = st.Save(fmt.Sprintf("background-%d", i), bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	var count atomic.Int64
	var stored atomic.Int64
	start := time.Now()
	var backgroundDuration time.Duration
	go func() {
		defer close(done)
		if slots == 0 {
			close(started)
			return
		}
		for batch := 0; batch < 8; batch += slots {
			var wg sync.WaitGroup
			for i := batch; i < min(batch+slots, 8); i++ {
				wg.Go(func() {
					a := &actions_model.ActionArtifact{StoragePath: fmt.Sprintf("background-%d", i), FileSize: int64(len(data))}
					res, e := CompressArtifactFromReader(t.Context(), st, a, policy, func() (io.ReadCloser, error) { once.Do(func() { close(started) }); return st.Open(a.StoragePath) }, "")
					if e != nil || !res.Compressed {
						t.Errorf("compression %d failed: %v", i, e)
						return
					}
					count.Add(1)
					stored.Add(res.StoredSize)
					if e = st.Delete(res.NewPath); e != nil {
						t.Error(e)
					}
				})
			}
			wg.Wait()
		}
		backgroundDuration = time.Since(start)
	}()
	<-started
	latencies := make([]float64, 0, 320)
	services := make([]float64, 0, 320)
	var overlap int
	arrivalStart := time.Now()
	for i := range 320 {
		arrival := arrivalStart.Add(time.Duration(i) * 2 * time.Millisecond)
		if remaining := time.Until(arrival); remaining > 0 {
			time.Sleep(remaining)
		}
		if artifactCompressionActive.Load() > 0 {
			overlap++
		}
		ts := time.Now()
		r, err := OpenArtifactReader(st, art)
		require.NoError(t, err)
		off := int64((i * 524287) % (len(data) - 4096))
		_, err = r.Seek(off, io.SeekStart)
		require.NoError(t, err)
		buf := make([]byte, 4096)
		_, err = io.ReadFull(r, buf)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		services = append(services, float64(time.Since(ts).Microseconds())/1000)
		latencies = append(latencies, float64(time.Since(arrival).Microseconds())/1000)
		require.Equal(t, data[off:off+4096], buf)
	}
	<-done
	runtime.ReadMemStats(&after)
	if slots > 0 {
		require.EqualValues(t, 8, count.Load())
		require.Positive(t, overlap)
	}
	require.Zero(t, artifactCompressionActive.Load())
	require.Zero(t, artifactCompressionTempReserved.Load())
	sort.Float64s(latencies)
	sort.Float64s(services)
	fmt.Printf("MIX priority=%t policy=%s slots=%d jobs=%d overlap=%d p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f service_p99_ms=%.3f compression_ms=%.3f stored=%d allocated=%d\n", priority, policy, slots, count.Load(), overlap, latencies[159], latencies[303], latencies[316], services[316], float64(backgroundDuration.Microseconds())/1000, stored.Load(), after.TotalAlloc-before.TotalAlloc)
}
