// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"container/list"
	"slices"
	"sync"
	"time"

	"github.com/SaveTheRbtz/zstd-seekable-format-go/pkg/framecache"
)

// storageCacheBudget bounds retained decoded backing arrays across readers.
// Active reads may temporarily retain evicted arrays; decoder workspaces and
// seek tables are separate from this cache budget.
type storageCacheBudget struct {
	mu          sync.Mutex
	limit, used int64
	lru         list.List
	shared      map[sharedStorageFrameKey]*storageCacheEntry
}

var decodedStorageCache = storageCacheBudget{limit: 32 * 1024 * 1024}

type storageCacheEntry struct {
	owner     *storageFrameCache
	id        int64
	data      []byte
	element   *list.Element
	sharedKey sharedStorageFrameKey
	expires   time.Time
}

type storageFrameCache struct {
	budget    *storageCacheBudget
	maxFrames int
	entries   []*storageCacheEntry // newest first; at most two entries
}

var _ framecache.Cache = (*storageFrameCache)(nil)

func (c *storageFrameCache) Get(id int64) ([]byte, bool) {
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, e := range c.entries {
		if e.id == id {
			copy(c.entries[1:i+1], c.entries[:i])
			c.entries[0] = e
			b.lru.MoveToFront(e.element)
			return e.data, true
		}
	}
	return nil, false
}

// remove requires the shared budget lock. Every retained allocation has one
// owner and one global LRU entry; removing either removes both.
func (b *storageCacheBudget) remove(e *storageCacheEntry) {
	if c := e.owner; c != nil {
		i := slices.Index(c.entries, e)
		c.entries = slices.Delete(c.entries, i, i+1)
	} else {
		delete(b.shared, e.sharedKey)
	}
	b.lru.Remove(e.element)
	b.used -= int64(cap(e.data))
	e.data = nil
}

func (c *storageFrameCache) Put(id int64, data []byte) {
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, e := range c.entries {
		if e.id == id {
			b.remove(e)
			break
		}
	}
	size := int64(cap(data))
	if c.maxFrames <= 0 || size == 0 || size > b.limit {
		return
	}
	for len(c.entries) >= c.maxFrames {
		b.remove(c.entries[len(c.entries)-1])
	}
	for size > b.limit-b.used || b.lru.Len() >= 4096 {
		entry, ok := b.lru.Back().Value.(*storageCacheEntry)
		if !ok {
			panic("invalid storage cache entry")
		}
		b.remove(entry)
	}
	e := &storageCacheEntry{owner: c, id: id, data: data}
	e.element = b.lru.PushFront(e)
	c.entries = slices.Insert(c.entries, 0, e)
	b.used += size
}

func (c *storageFrameCache) Clear() {
	b := c.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(c.entries) > 0 {
		b.remove(c.entries[len(c.entries)-1])
	}
}
