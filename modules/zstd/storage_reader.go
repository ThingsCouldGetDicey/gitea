// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"sync"

	seekable "github.com/SaveTheRbtz/zstd-seekable-format-go/pkg"
	"github.com/SaveTheRbtz/zstd-seekable-format-go/pkg/framecache"
	codec "github.com/klauspost/compress/zstd"
)

const storageMaxFrame = 4 * 1024 * 1024

// DecodeAll is concurrent-safe. Share a bounded number of decoder workspaces,
// not decoded data or an object handle, across requests.
var storageDecoder = sync.OnceValues(func() (*codec.Decoder, error) {
	return codec.NewReader(nil, codec.WithDecoderConcurrency(min(2, runtime.GOMAXPROCS(0))), codec.WithDecoderLowmem(true), codec.WithDecoderMaxWindow(storageMaxFrame), codec.WithDecoderMaxMemory(storageMaxFrame))
})

// Limit the extra two-frame caches to eight simultaneous readers. Other
// readers use the previous single-frame behavior. Nothing is cached after Close.
var storageCacheSlots = make(chan struct{}, 8)

type StorageReader struct {
	mu         sync.Mutex
	reader     *seekable.Reader
	source     io.ReadSeekCloser
	extraCache bool
	closeErr   error
}

var (
	_ io.ReadSeekCloser = (*StorageReader)(nil)
	_ io.ReaderAt       = (*StorageReader)(nil)
)

// NewStorageReader reads immutable seekable objects whose frames are at most
// 4 MiB. The caller retains ownership of source if construction fails. On
// success, Close owns the source. Intended for explicitly encoded objects,
// not arbitrary legacy zstd logs with larger windows.
func NewStorageReader(source io.ReadSeekCloser) (*StorageReader, error) {
	return newStorageReader(source, nil, storageMetadataReadSize)
}

// NewStorageReaderSmallMetadata uses a smaller tail probe for objects with small seek tables.
func NewStorageReaderSmallMetadata(source io.ReadSeekCloser) (*StorageReader, error) {
	return newStorageReader(source, nil, 1024)
}

// NewVersionedStorageReader allows reuse only for a stable backend identity and
// a strongly versioned immutable object. Callers must still open and validate
// the object on every request. Do not use a timestamp as a version.
func NewVersionedStorageReader(source io.ReadSeekCloser, key StorageVersionKey) (*StorageReader, error) {
	identity := reflect.ValueOf(key.Backend)
	if identity.Kind() != reflect.Pointer || identity.IsNil() || key.Object == "" || key.Version == "" {
		return NewStorageReader(source)
	}
	return newStorageReader(source, &key, storageMetadataReadSize)
}

func newStorageReader(source io.ReadSeekCloser, key *StorageVersionKey, metadataReadSize int) (*StorageReader, error) {
	decoder, err := storageDecoder()
	if err != nil {
		return nil, err
	}
	ret := &StorageReader{source: source}
	maxFrames := 1
	if key == nil {
		select {
		case storageCacheSlots <- struct{}{}:
			ret.extraCache = true
			maxFrames = 2
		default:
		}
	}
	env := &storageReadEnvironment{source: source, metadataReadSize: metadataReadSize}
	var cache framecache.Cache = &storageFrameCache{budget: &decodedStorageCache, maxFrames: maxFrames}
	if key != nil {
		cache = &versionedStorageCache{budget: &decodedStorageCache, key: *key}
	}
	r, err := seekable.NewReader(source, decoder, seekable.WithReaderEnvironment(env), seekable.WithReaderFrameCache(cache))
	env.tail = nil
	if err != nil {
		ret.releaseSlot()
		return nil, err
	}
	table, err := r.SeekTable()
	if err != nil {
		_ = r.Close()
		ret.releaseSlot()
		return nil, err
	}
	for i := int64(0); i < table.NumFrames(); i++ {
		entry, ok := table.EntryByID(i)
		if !ok || entry.DecompressedSize > storageMaxFrame || entry.CompressedSize > storageMaxFrame+128*1024 || entry.CompressedOffset > uint64(env.dataEnd) || uint64(entry.CompressedSize) > uint64(env.dataEnd)-entry.CompressedOffset {
			_ = r.Close()
			ret.releaseSlot()
			return nil, fmt.Errorf("storage zstd frame %d exceeds supported size", i)
		}
	}
	ret.reader = r
	return ret, nil
}

func (r *StorageReader) releaseSlot() {
	if r.extraCache {
		<-storageCacheSlots
		r.extraCache = false
	}
}

func (r *StorageReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reader == nil {
		return 0, io.ErrClosedPipe
	}
	return r.reader.Read(p)
}

func (r *StorageReader) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reader == nil {
		return 0, io.ErrClosedPipe
	}
	return r.reader.Seek(offset, whence)
}

func (r *StorageReader) ReadAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reader == nil {
		return 0, io.ErrClosedPipe
	}
	return r.reader.ReadAt(p, off)
}

func (r *StorageReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reader == nil {
		return r.closeErr
	}
	r.closeErr = errors.Join(r.reader.Close(), r.source.Close())
	r.reader = nil
	r.source = nil
	r.releaseSlot()
	return r.closeErr
}
