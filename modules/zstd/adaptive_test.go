// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"errors"
	"io"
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
