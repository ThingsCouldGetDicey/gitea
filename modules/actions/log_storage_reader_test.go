// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package actions

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"gitea.dev/modules/setting"
	"gitea.dev/modules/storage"
	"gitea.dev/modules/test"
	"gitea.dev/modules/zstd"

	"github.com/stretchr/testify/require"
)

type logReadCounter struct {
	r                    *bytes.Reader
	calls, bytes, closes int
}

func (r *logReadCounter) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.calls++
	r.bytes += n
	return n, err
}
func (r *logReadCounter) Seek(o int64, w int) (int64, error) { return r.r.Seek(o, w) }
func (r *logReadCounter) Close() error                       { r.closes++; return nil }

func logReaderFixture(t testing.TB, blockSize int) (plain, encoded []byte) {
	t.Helper()
	var data, compressed bytes.Buffer
	timestamp := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 32000 {
		fmt.Fprintln(&data, FormatLog(timestamp.Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("step %04d output %s checksum %08x", i, strings.Repeat("compile and test packages ", i%10+1), uint32(i*104729))))
	}
	w, err := zstd.NewSeekableWriter(&compressed, blockSize)
	require.NoError(t, err)
	_, err = w.Write(data.Bytes())
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return data.Bytes(), compressed.Bytes()
}

func openLogReaderCandidate(source io.ReadSeekCloser, optimized bool) (io.ReadSeekCloser, error) {
	if optimized {
		return zstd.NewStorageReaderSmallMetadata(source)
	}
	return zstd.NewSeekableReader(source, zstd.WithDecoderConcurrency(1))
}

func TestLogStorageReaderCandidate(t *testing.T) {
	data, encoded := logReaderFixture(t, logZstdBlockSize)
	for _, optimized := range []bool{false, true} {
		t.Run(strconv.FormatBool(optimized), func(t *testing.T) {
			source := &logReadCounter{r: bytes.NewReader(encoded)}
			r, err := openLogReaderCandidate(source, optimized)
			require.NoError(t, err)
			for _, off := range []int64{0, logZstdBlockSize - 100, logZstdBlockSize + 100, int64(len(data) - 4096)} {
				_, err = r.Seek(off, io.SeekStart)
				require.NoError(t, err)
				buf := make([]byte, 4096)
				_, err = io.ReadFull(r, buf)
				require.NoError(t, err)
				require.Equal(t, data[off:off+4096], buf)
			}
			require.NoError(t, r.Close())
			require.Equal(t, 1, source.closes)
			t.Logf("encoded=%d decoded=%d source_reads=%d source_bytes=%d", len(encoded), len(data), source.calls, source.bytes)
		})
	}
}

func TestLogStorageLegacyGeometry(t *testing.T) {
	data, encoded := logReaderFixture(t, 5*1024*1024)
	source := &logReadCounter{r: bytes.NewReader(encoded)}
	old, err := openLogReaderCandidate(source, false)
	require.NoError(t, err)
	got, err := io.ReadAll(old)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.NoError(t, old.Close())
	source = &logReadCounter{r: bytes.NewReader(encoded)}
	_, err = openLogReaderCandidate(source, true)
	require.Error(t, err)
	require.NoError(t, source.Close())
}

func BenchmarkLogStorageReaderCandidate(b *testing.B) {
	data, encoded := logReaderFixture(b, logZstdBlockSize)
	for _, optimized := range []bool{false, true} {
		b.Run(strconv.FormatBool(optimized), func(b *testing.B) {
			buf := make([]byte, 64*1024)
			var calls, readBytes int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				source := &logReadCounter{r: bytes.NewReader(encoded)}
				r, err := openLogReaderCandidate(source, optimized)
				if err != nil {
					b.Fatal(err)
				}
				off := int64((i * 104729) % (len(data) - len(buf)))
				if _, err = r.Seek(off, io.SeekStart); err != nil {
					b.Fatal(err)
				}
				if _, err = io.ReadFull(r, buf); err != nil {
					b.Fatal(err)
				}
				if !bytes.Equal(buf, data[off:off+int64(len(buf))]) {
					b.Fatal("wrong bytes")
				}
				if err = r.Close(); err != nil {
					b.Fatal(err)
				}
				calls += int64(source.calls)
				readBytes += int64(source.bytes)
			}
			b.ReportMetric(float64(calls)/float64(b.N), "source_reads/op")
			b.ReportMetric(float64(readBytes)/float64(b.N), "source_bytes/op")
		})
	}
}

func TestLogStorageReaderRoutes(t *testing.T) {
	st, err := storage.NewLocalStorage(t.Context(), &setting.Storage{Path: t.TempDir()})
	require.NoError(t, err)
	defer test.MockVariableValue(&storage.Actions, st)()
	defer test.MockVariableValue(&setting.Actions.LogStorageBoundedReader, true)()
	data, encoded := logReaderFixture(t, logZstdBlockSize)
	legacyData, legacyEncoded := logReaderFixture(t, 5*1024*1024)
	for _, tc := range []struct {
		name             string
		encoded, data    []byte
		enabled, bounded bool
	}{
		{"new" + setting.BoundedLogSuffix, encoded, data, true, true},
		{"new-disabled" + setting.BoundedLogSuffix, encoded, data, false, false},
		{"old.zst", legacyEncoded, legacyData, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer test.MockVariableValue(&setting.Actions.LogStorageBoundedReader, tc.enabled)()
			_, err := st.Save(tc.name, bytes.NewReader(tc.encoded), int64(len(tc.encoded)))
			require.NoError(t, err)
			r, err := OpenLogs(t.Context(), true, tc.name)
			require.NoError(t, err)
			_, bounded := r.(*zstd.StorageReader)
			require.Equal(t, tc.bounded, bounded)
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, tc.data, got)
			require.NoError(t, r.Close())
		})
	}
}
