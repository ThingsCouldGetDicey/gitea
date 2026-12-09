// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionedStorageCacheIdentityExpiryAndBudget(t *testing.T) {
	b := &storageCacheBudget{limit: 12}
	backend := new(int)
	other := new(int)
	key := StorageVersionKey{Backend: backend, Object: "publication/a", Version: "etag-1"}
	a := &versionedStorageCache{budget: b, key: key}
	a.Put(0, make([]byte, 1, 5))
	a.Clear()
	second := &versionedStorageCache{budget: b, key: key}
	_, ok := second.Get(0)
	require.True(t, ok)
	for _, k := range []StorageVersionKey{{Backend: other, Object: key.Object, Version: key.Version}, {Backend: backend, Object: "publication/b", Version: key.Version}, {Backend: backend, Object: key.Object, Version: "etag-2"}} {
		c := &versionedStorageCache{budget: b, key: k}
		_, ok := c.Get(0)
		require.False(t, ok)
	}
	b.shared[sharedStorageFrameKey{key, 0}].expires = time.Now().Add(-time.Second)
	_, ok = second.Get(0)
	require.False(t, ok)
	require.Zero(t, b.used)
	a.Put(0, make([]byte, 1, 8))
	private := &storageFrameCache{budget: b, maxFrames: 1}
	private.Put(0, make([]byte, 1, 8))
	_, ok = a.Get(0)
	require.False(t, ok)
	require.EqualValues(t, 8, b.used)
	private.Clear()
	require.Zero(t, b.used)
}

func TestVersionedStorageCacheConcurrentBudget(t *testing.T) {
	b := &storageCacheBudget{limit: 32768}
	key := StorageVersionKey{Backend: new(int), Object: "object", Version: "etag"}
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			c := &versionedStorageCache{budget: b, key: key}
			for j := range 100 {
				c.Put(int64(i*100+j), make([]byte, 1024))
				_, _ = c.Get(int64(j))
				c.Clear()
				b.mu.Lock()
				used, limit := b.used, b.limit
				b.mu.Unlock()
				assert.LessOrEqual(t, used, limit)
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, b.used, b.limit)
	require.Len(t, b.shared, b.lru.Len())
}
