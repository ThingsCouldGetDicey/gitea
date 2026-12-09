// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package storage

import (
	"bytes"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"gitea.dev/modules/setting"
	"gitea.dev/modules/zstd"

	"github.com/stretchr/testify/require"
)

type decodedReadCounter struct{ gets atomic.Int64 }

func (c *decodedReadCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		c.gets.Add(1)
	}
	return http.DefaultTransport.RoundTrip(req)
}

func testDecodedStorage(t *testing.T, st ObjectStorage, counter *decodedReadCounter) {
	t.Helper()
	data := bytes.Repeat([]byte("native remote compression storage\n"), 60000)
	var encoded bytes.Buffer
	w, err := zstd.NewSeekableWriter(&encoded, 256*1024, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	const path = "native-decoded-qualification.zst"
	_, err = st.Save(path, bytes.NewReader(encoded.Bytes()), int64(encoded.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Delete(path)) }()
	if counter != nil {
		counter.gets.Store(0)
	}
	obj, err := st.Open(path)
	require.NoError(t, err)
	old, err := zstd.NewSeekableReader(obj, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxWindow(4*1024*1024))
	require.NoError(t, err)
	got, err := io.ReadAll(old)
	require.NoError(t, err)
	require.NoError(t, old.Close())
	require.Equal(t, data, got)
	var previous int64
	if counter != nil {
		previous = counter.gets.Swap(0)
	}
	r, err := OpenSeekable(st, path)
	require.NoError(t, err)
	got, err = io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)
	if counter != nil {
		native := counter.gets.Load()
		t.Logf("decoded GET requests: previous=%d native=%d", previous, native)
		require.EqualValues(t, 2, native)
		require.Less(t, native, previous)
	}
	ra, ok := r.(io.ReaderAt)
	require.True(t, ok)
	buf := make([]byte, 4096)
	off := int64(256*1024 - 100)
	_, err = ra.ReadAt(buf, off)
	require.NoError(t, err)
	require.Equal(t, data[off:off+int64(len(buf))], buf)
	require.NoError(t, r.Close())
}

func TestDecodedStorageAzure(t *testing.T) {
	st := newAzureBlobTestStorage(t, "native-decoded")
	counter := &decodedReadCounter{}
	st.client.Transport = counter
	testDecodedStorage(t, st, counter)
}

func TestDecodedStorageS3(t *testing.T) {
	st, err := NewStorage(setting.S3StorageType, prepareS3StorageConfig(t, "native-decoded"))
	require.NoError(t, err)
	testDecodedStorage(t, st, nil)
}

func TestDecodedStorageAzureVersionedCache(t *testing.T) {
	st := newAzureBlobTestStorage(t, "versioned-decoded")
	counter := &decodedReadCounter{}
	st.client.Transport = counter
	const path = "versioned-qualification.zst"
	write := func(data []byte) {
		t.Helper()
		var encoded bytes.Buffer
		w, err := zstd.NewSeekableWriter(&encoded, 256*1024, zstd.WithEncoderConcurrency(1))
		require.NoError(t, err)
		_, err = w.Write(data)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		_, err = st.Save(path, bytes.NewReader(encoded.Bytes()), int64(encoded.Len()))
		require.NoError(t, err)
	}
	read := func(open func(ObjectStorage, string) (io.ReadSeekCloser, error), data []byte) {
		t.Helper()
		r, err := open(st, path)
		require.NoError(t, err)
		defer r.Close()
		at, ok := r.(io.ReaderAt)
		require.True(t, ok)
		buf := make([]byte, 4096)
		_, err = at.ReadAt(buf, 256*1024-100)
		require.NoError(t, err)
		require.Equal(t, data[256*1024-100:256*1024-100+4096], buf)
	}
	first := bytes.Repeat([]byte("a"), 1024*1024)
	second := bytes.Repeat([]byte("b"), len(first))
	write(first)
	defer st.Delete(path)
	counter.gets.Store(0)
	for range 10 {
		read(OpenSeekable, first)
	}
	baseline := counter.gets.Swap(0)
	for range 10 {
		read(OpenVersionedSeekable, first)
	}
	warm := counter.gets.Swap(0)
	t.Logf("ten separate opens: uncached GET=%d shared GET=%d", baseline, warm)
	require.Less(t, warm, baseline)
	write(second)
	read(OpenVersionedSeekable, second)
	require.NoError(t, st.Delete(path))
	_, err := OpenVersionedSeekable(st, path)
	require.Error(t, err)
}
