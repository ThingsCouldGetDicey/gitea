// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/test"
	"github.com/stretchr/testify/require"
	"io"
	"os"
	"runtime"
	"sort"
	"testing"
	"time"
)

func TestQualificationRealArtifactCorpus(t *testing.T) {
	if os.Getenv("QUAL_CORPUS") == "" {
		t.Skip("opt-in real corpus qualification")
	}
	data, err := os.ReadFile(os.Getenv("QUAL_CORPUS"))
	require.NoError(t, err)
	policy := setting.ArtifactCompressionPolicy(os.Getenv("QUAL_POLICY"))
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionConcurrency, 1)()
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionMaxSize, int64(256*1024*1024))()
	st := newTestLocalStorage(t)
	const path = "original.chunk"
	_, err = st.Save(path, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	art := &actions_model.ActionArtifact{StoragePath: path, FileSize: int64(len(data)), FileCompressedSize: int64(len(data))}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	res, err := CompressArtifactIfBeneficial(t.Context(), st, art, policy)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	if res.Compressed {
		art.StoragePath = res.NewPath
		art.StorageEncoding = res.Encoding
		art.FileCompressedSize = res.StoredSize
	}
	reader, err := OpenArtifactReader(st, art)
	require.NoError(t, err)
	h := sha256.New()
	n, err := io.Copy(h, reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	want := sha256.Sum256(data)
	require.Equal(t, want[:], h.Sum(nil))
	require.Equal(t, int64(len(data)), n)
	// 30 deterministic independent 4 KiB reads, including reader open and close.
	var ranges []float64
	buf := make([]byte, 4096)
	for i := 0; i < 30; i++ {
		off := int64((i * 524287) % (len(data) - len(buf)))
		ts := time.Now()
		r, err := OpenArtifactReader(st, art)
		require.NoError(t, err)
		_, err = r.Seek(off, io.SeekStart)
		require.NoError(t, err)
		_, err = io.ReadFull(r, buf)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		ranges = append(ranges, float64(time.Since(ts).Microseconds())/1000)
		require.Equal(t, data[off:off+int64(len(buf))], buf)
	}
	sort.Float64s(ranges)
	fmt.Printf("QUAL policy=%s input=%d stored=%d compressed=%t attempt_ms=%.3f alloc=%d range_p50_ms=%.3f range_p95_ms=%.3f\n", policy, len(data), art.FileCompressedSize, res.Compressed, float64(elapsed.Microseconds())/1000, after.TotalAlloc-before.TotalAlloc, ranges[15], ranges[28])
}
