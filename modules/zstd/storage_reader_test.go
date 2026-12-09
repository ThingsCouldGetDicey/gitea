// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type countedStorageSource struct {
	*bytes.Reader
	reads, closed int
}

func (s *countedStorageSource) Read(p []byte) (int, error) { s.reads++; return s.Reader.Read(p) }
func (s *countedStorageSource) ReadAt(p []byte, off int64) (int, error) {
	s.reads++
	return s.Reader.ReadAt(p, off)
}
func (s *countedStorageSource) Close() error { s.closed++; return nil }

func storageReaderFixture(t testing.TB, blockSize int, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewSeekableWriter(&buf, blockSize, WithEncoderConcurrency(1))
	require.NoError(t, err)
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestStorageReaderNativeOffsetsAndCache(t *testing.T) {
	const block = 512 * 1024
	data := append(bytes.Repeat([]byte("a"), block), bytes.Repeat([]byte("b"), block)...)
	data = append(data, bytes.Repeat([]byte("c"), block)...)
	source := &countedStorageSource{Reader: bytes.NewReader(storageReaderFixture(t, block, data))}
	r, err := NewStorageReader(source)
	require.NoError(t, err)
	defer r.Close()
	require.True(t, r.extraCache)
	_, err = r.Seek(17, io.SeekStart)
	require.NoError(t, err)
	buf := make([]byte, 4096)
	for _, off := range []int64{0, block} {
		n, err := r.ReadAt(buf, off)
		require.NoError(t, err)
		require.Len(t, buf, n)
		require.Equal(t, data[off:off+int64(n)], buf)
	}
	calls := source.reads
	for range 5 {
		for _, off := range []int64{0, block} {
			_, err := r.ReadAt(buf, off)
			require.NoError(t, err)
			require.Equal(t, data[off:off+int64(len(buf))], buf)
		}
	}
	require.Equal(t, calls, source.reads, "alternating cached blocks must not trigger storage reads")
	pos, err := r.Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	require.EqualValues(t, 17, pos)
	n, err := r.ReadAt(buf, int64(len(data)-2))
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 2, n)
	require.Equal(t, data[len(data)-2:], buf[:n])
	n, err = r.ReadAt(buf, block-2)
	require.NoError(t, err)
	require.Equal(t, data[block-2:block-2+n], buf)
	require.NoError(t, r.Close())
	require.NoError(t, r.Close())
	require.Equal(t, 1, source.closed)
	_, err = r.ReadAt(buf, 0)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestStorageReaderAdmissionAndIsolation(t *testing.T) {
	data := bytes.Repeat([]byte("first"), 1000)
	encoded := storageReaderFixture(t, 512, data)
	start := len(storageCacheSlots)
	var readers []*StorageReader
	for i := 0; i < cap(storageCacheSlots)+2; i++ {
		source := &countedStorageSource{Reader: bytes.NewReader(encoded)}
		r, err := NewStorageReader(source)
		require.NoError(t, err)
		readers = append(readers, r)
	}
	require.Len(t, storageCacheSlots, cap(storageCacheSlots))
	require.False(t, readers[len(readers)-1].extraCache)
	var wg sync.WaitGroup
	for _, r := range readers {
		wg.Go(func() {
			buf := make([]byte, len(data))
			_, err := r.ReadAt(buf, 0)
			require.NoError(t, err)
			require.Equal(t, data, buf)
		})
	}
	wg.Wait()
	other := bytes.Repeat([]byte("other"), 1000)
	r, err := NewStorageReader(&countedStorageSource{Reader: bytes.NewReader(storageReaderFixture(t, 512, other))})
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, other, got)
	require.NoError(t, r.Close())
	for _, r := range readers {
		require.NoError(t, r.Close())
	}
	require.Len(t, storageCacheSlots, start)
	malformed := &countedStorageSource{Reader: bytes.NewReader([]byte("invalid"))}
	_, err = NewStorageReader(malformed)
	require.Error(t, err)
	require.Zero(t, malformed.closed)
	require.Len(t, storageCacheSlots, start)
	oversized := &countedStorageSource{Reader: bytes.NewReader(storageReaderFixture(t, storageMaxFrame+1, make([]byte, storageMaxFrame+1)))}
	_, err = NewStorageReader(oversized)
	require.ErrorContains(t, err, "exceeds supported size")
	require.Len(t, storageCacheSlots, start)
}

func BenchmarkStorageReader(b *testing.B) {
	const block = 512 * 1024
	data := bytes.Repeat([]byte("source code for benchmark, line of text\n"), 60000)
	encoded := storageReaderFixture(b, block, data)
	for _, pattern := range []string{"cold-open", "alternating", "sequential"} {
		for _, native := range []bool{false, true} {
			name := "previous"
			if native {
				name = "native"
			}
			b.Run(pattern+"/"+name, func(b *testing.B) {
				open := func() (io.ReadSeekCloser, error) {
					source := &countedStorageSource{Reader: bytes.NewReader(encoded)}
					if native {
						return NewStorageReader(source)
					}
					return NewSeekableReader(source, WithDecoderConcurrency(1), WithDecoderLowmem(true), WithDecoderMaxWindow(storageMaxFrame))
				}
				buf := make([]byte, 4096)
				var r io.ReadSeekCloser
				if pattern != "cold-open" {
					var err error
					r, err = open()
					require.NoError(b, err)
					defer r.Close()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if pattern == "cold-open" {
						var err error
						r, err = open()
						require.NoError(b, err)
					}
					off := int64((i % 2) * block)
					if pattern == "sequential" {
						off = int64((i * 4096) % (len(data) - 4096))
					}
					_, err := r.Seek(off, io.SeekStart)
					require.NoError(b, err)
					_, err = io.ReadFull(r, buf)
					require.NoError(b, err)
					if pattern == "cold-open" {
						require.NoError(b, r.Close())
					}
				}
			})
		}
	}
}
