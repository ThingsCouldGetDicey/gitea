// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

type sequentialStorageSource struct {
	reader       *bytes.Reader
	seeks, reads int
}

func (s *sequentialStorageSource) Read(p []byte) (int, error) { s.reads++; return s.reader.Read(p) }
func (s *sequentialStorageSource) Seek(off int64, whence int) (int64, error) {
	s.seeks++
	return s.reader.Seek(off, whence)
}
func (s *sequentialStorageSource) Close() error { return nil }

func TestStorageEnvironmentCoalescesMetadataAndSequentialReads(t *testing.T) {
	data := bytes.Repeat([]byte("storage metadata and sequential read\n"), 40000)
	encoded := storageReaderFixture(t, 256*1024, data)
	source := &sequentialStorageSource{reader: bytes.NewReader(encoded)}
	r, err := NewStorageReader(source)
	require.NoError(t, err)
	defer r.Close()
	require.Equal(t, 1, source.reads)
	before := source.seeks
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.Equal(t, before+1, source.seeks, "contiguous frame reads must not seek again")
}

func TestStorageEnvironmentLargeTableAndInvalidBounds(t *testing.T) {
	data := bytes.Repeat([]byte("abcd"), 50000)
	encoded := storageReaderFixture(t, 128, data)
	source := &sequentialStorageSource{reader: bytes.NewReader(encoded)}
	r, err := NewStorageReader(source)
	require.NoError(t, err)
	defer r.Close()
	require.Equal(t, 2, source.reads, "large table needs a second read")
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)
	// A tiny file with a claimed huge frame count must be rejected before allocation.
	forged := bytes.Clone(encoded)
	binary.LittleEndian.PutUint32(forged[len(forged)-9:], 100000000)
	_, err = NewStorageReader(&sequentialStorageSource{reader: bytes.NewReader(forged)})
	require.ErrorContains(t, err, "exceeds supported bounds")
}
