// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"context"
	"io"
	"sync"
	"time"
)

// Cooperative priority is bounded per quantum: it neither preempts a codec
// nor holds a permit across network writes to a slow client. A continuous
// foreground workload cannot prevent compression from making progress.
const compressionYieldLimit = 2 * time.Millisecond

type artifactReadActivity struct {
	mu     sync.Mutex
	active int
	idle   chan struct{}
}

var foregroundArtifactActivity artifactReadActivity

func (a *artifactReadActivity) begin() func() {
	a.mu.Lock()
	if a.active == 0 {
		a.idle = make(chan struct{})
	}
	a.active++
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		a.active--
		if a.active == 0 {
			close(a.idle)
		}
		a.mu.Unlock()
	}
}

func (a *artifactReadActivity) yield(ctx context.Context, limit time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	if a.active == 0 {
		a.mu.Unlock()
		return nil
	}
	idle := a.idle
	a.mu.Unlock()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-idle:
	case <-timer.C:
	}
	return ctx.Err()
}

// Count actual reads, rather than the lifetime of an open artifact. The
// verification path intentionally bypasses this wrapper.
type foregroundArtifactReader struct {
	io.ReadSeekCloser
	at io.ReaderAt
}

func (r *foregroundArtifactReader) Read(p []byte) (int, error) {
	done := foregroundArtifactActivity.begin()
	defer done()
	return r.ReadSeekCloser.Read(p)
}

func (r *foregroundArtifactReader) ReadAt(p []byte, off int64) (int, error) {
	done := foregroundArtifactActivity.begin()
	defer done()
	return r.at.ReadAt(p, off)
}

// Yield at byte-quantum boundaries, not every tiny io.Copy read. The reader
// is private to one compression attempt; preserve source errors unchanged.
type compressionPriorityReader struct {
	ctx                context.Context
	source             io.Reader
	remaining, quantum int
}

func (r *compressionPriorityReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		if err := foregroundArtifactActivity.yield(r.ctx, compressionYieldLimit); err != nil {
			return 0, err
		}
		r.remaining = r.quantum
	}
	n, err := r.source.Read(p[:min(len(p), r.remaining)])
	r.remaining -= n
	return n, err
}
