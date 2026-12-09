// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import "time"

// StorageVersionKey identifies one version within one backend instance.
// Backend must be a comparable, stable, non-nil identity (a backend pointer).
// Holding the identity prevents pointer reuse while cache entries exist.
type StorageVersionKey struct {
	Backend         any
	Object, Version string
}
type sharedStorageFrameKey struct {
	object StorageVersionKey
	frame  int64
}
type versionedStorageCache struct {
	budget *storageCacheBudget
	key    StorageVersionKey
}

const versionedStorageTTL = time.Minute

func (c *versionedStorageCache) Get(id int64) ([]byte, bool) {
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	e := b.shared[sharedStorageFrameKey{c.key, id}]
	if e == nil {
		return nil, false
	}
	if !time.Now().Before(e.expires) {
		b.remove(e)
		return nil, false
	}
	b.lru.MoveToFront(e.element)
	return e.data, true
}

func (c *versionedStorageCache) Put(id int64, data []byte) {
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	key := sharedStorageFrameKey{c.key, id}
	size := int64(cap(data))
	if size == 0 || size > b.limit {
		return
	}
	if old := b.shared[key]; old != nil {
		b.remove(old)
	}
	for size > b.limit-b.used || b.lru.Len() >= 4096 {
		e, ok := b.lru.Back().Value.(*storageCacheEntry)
		if !ok {
			panic("invalid storage cache entry")
		}
		b.remove(e)
	}
	if b.shared == nil {
		b.shared = make(map[sharedStorageFrameKey]*storageCacheEntry)
	}
	e := &storageCacheEntry{data: data, sharedKey: key, expires: time.Now().Add(versionedStorageTTL)}
	e.element = b.lru.PushFront(e)
	b.shared[key] = e
	b.used += size
}

// A request closing must not remove another request's cached immutable data.
// The shared budget and expiry-on-lookup govern retention.
func (c *versionedStorageCache) Clear() {}
