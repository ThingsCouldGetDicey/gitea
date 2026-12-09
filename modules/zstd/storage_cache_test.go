// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageCacheGlobalBudget(t *testing.T) {
	b := &storageCacheBudget{limit: 12}
	a := &storageFrameCache{budget: b, maxFrames: 2}
	c := &storageFrameCache{budget: b, maxFrames: 2}
	a.Put(0, make([]byte, 1, 5))
	a.Put(1, make([]byte, 1, 5))
	_, ok := a.Get(0)
	require.True(t, ok)
	c.Put(0, make([]byte, 1, 5))
	require.EqualValues(t, 10, b.used)
	_, ok = a.Get(1)
	require.False(t, ok)
	_, ok = a.Get(0)
	require.True(t, ok)
	c.Put(0, make([]byte, 1, 13))
	_, ok = c.Get(0)
	require.False(t, ok)
	require.EqualValues(t, 5, b.used)
	a.Clear()
	a.Clear()
	c.Clear()
	require.Zero(t, b.used)
	require.Zero(t, b.lru.Len())
}

func TestStorageCacheConcurrentReaders(t *testing.T) {
	const block = 512 * 1024
	data := bytes.Repeat([]byte("x"), block*2)
	encoded := storageReaderFixture(t, block, data)
	var wg sync.WaitGroup
	for range 48 {
		wg.Go(func() {
			r, err := NewStorageReader(&countedStorageSource{Reader: bytes.NewReader(encoded)})
			if !assert.NoError(t, err) {
				return
			}
			defer r.Close()
			buf := make([]byte, 4096)
			for i := range 12 {
				off := int64(i % 2 * block)
				_, err = r.ReadAt(buf, off)
				assert.NoError(t, err)
				assert.Equal(t, data[off:off+int64(len(buf))], buf)
				decodedStorageCache.mu.Lock()
				used, limit := decodedStorageCache.used, decodedStorageCache.limit
				decodedStorageCache.mu.Unlock()
				assert.LessOrEqual(t, used, limit)
			}
		})
	}
	wg.Wait()
	decodedStorageCache.mu.Lock()
	defer decodedStorageCache.mu.Unlock()
	require.Zero(t, decodedStorageCache.used)
	require.Zero(t, decodedStorageCache.lru.Len())
}
