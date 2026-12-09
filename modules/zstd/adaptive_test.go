// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

type fullFrameErrorSource struct{ err error }

func (s fullFrameErrorSource) Read(p []byte) (int, error) { clear(p); return len(p), s.err }

type alwaysFailWriter struct{ err error }

func (w alwaysFailWriter) Write([]byte) (int, error) { return 0, w.err }

func TestAdaptiveSeekableErrors(t *testing.T) {
	var dst bytes.Buffer
	injected := errors.New("injected read failure")
	_, err := CopyAdaptiveSeekable(&dst, fullFrameErrorSource{err: injected}, 512)
	require.ErrorIs(t, err, injected)
	require.Empty(t, dst.Bytes())
	_, err = CopyAdaptiveSeekable(alwaysFailWriter{injected}, bytes.NewReader(make([]byte, 512)), 512)
	require.ErrorIs(t, err, injected)
	_, err = CopyAdaptiveSeekable(&dst, bytes.NewReader(nil), 0)
	require.Error(t, err)
}

func TestAdaptiveSeekableOldReaderCompatibility(t *testing.T) {
	data := bytes.Repeat([]byte("adaptive preserves the format\n"), 50000)
	var dst bytes.Buffer
	n, err := CopyAdaptiveSeekable(&dst, bytes.NewReader(data), 512*1024)
	require.NoError(t, err)
	require.EqualValues(t, len(data), n)
	r, err := NewSeekableReader(bytes.NewReader(dst.Bytes()), WithDecoderConcurrency(1))
	require.NoError(t, err)
	defer r.Close()
	actual, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, actual)
}

func TestAdaptiveSizedSeekable(t *testing.T) {
	const large, small = 512 * 1024, 128 * 1024
	data := make([]byte, 2*large+small+23)
	random := rand.NewChaCha8([32]byte{1})
	_, err := random.Read(data[large : large+small])
	require.NoError(t, err)
	var dst bytes.Buffer
	n, err := CopyAdaptiveSizedSeekable(&dst, bytes.NewReader(data), large, small)
	require.NoError(t, err)
	require.EqualValues(t, len(data), n)
	r, err := NewStorageReader(&countedStorageSource{Reader: bytes.NewReader(dst.Bytes())})
	require.NoError(t, err)
	defer r.Close()
	table, err := r.reader.SeekTable()
	require.NoError(t, err)
	for i, want := range []int{large, small, large, 23} {
		entry, ok := table.EntryByID(int64(i))
		require.True(t, ok)
		require.EqualValues(t, want, entry.DecompressedSize)
	}
	require.EqualValues(t, 4, table.NumFrames())
	for _, off := range []int64{0, large - 2, large + small - 2, 2*large + small - 100} {
		buf := make([]byte, 100)
		_, err := r.ReadAt(buf, off)
		require.NoError(t, err)
		require.Equal(t, data[off:off+100], buf)
	}
	old, err := NewSeekableReader(bytes.NewReader(dst.Bytes()), WithDecoderConcurrency(1))
	require.NoError(t, err)
	defer old.Close()
	decoded, err := io.ReadAll(old)
	require.NoError(t, err)
	require.Equal(t, data, decoded)
	_, err = CopyAdaptiveSizedSeekable(io.Discard, bytes.NewReader(data), small, large)
	require.Error(t, err)
}
