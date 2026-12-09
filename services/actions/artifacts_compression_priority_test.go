// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/test"

	"github.com/stretchr/testify/require"
)

func TestArtifactReadActivity(t *testing.T) {
	var a artifactReadActivity
	require.NoError(t, a.yield(t.Context(), time.Hour))
	done := a.begin()
	other := a.begin()
	a.mu.Lock()
	idle := a.idle
	a.mu.Unlock()
	done()
	select {
	case <-idle:
		t.Fatal("closed while another read active")
	default:
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, a.yield(ctx, time.Hour), context.Canceled)
	require.NoError(t, a.yield(t.Context(), time.Millisecond)) // bounded even while active
	other()
	select {
	case <-idle:
	default:
		t.Fatal("idle not signaled")
	}
	require.NoError(t, a.yield(t.Context(), time.Hour))
}

func TestArtifactCompressionForegroundPriority(t *testing.T) {
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionForegroundPriority, true)()
	st := newTestLocalStorage(t)
	data := bytes.Repeat([]byte("foreground compressed payload\n"), 50000)
	a := &actions_model.ActionArtifact{StoragePath: "priority", FileSize: int64(len(data))}
	_, err := st.Save(a.StoragePath, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	for _, policy := range []setting.ArtifactCompressionPolicy{setting.ArtifactCompressionBalanced, setting.ArtifactCompressionAdaptive} {
		res, err := CompressArtifactIfBeneficial(t.Context(), st, a, policy)
		require.NoError(t, err)
		require.True(t, res.Compressed)
		candidate := *a
		candidate.StoragePath = res.NewPath
		candidate.StorageEncoding = res.Encoding
		r, err := OpenArtifactReader(st, &candidate)
		require.NoError(t, err)
		at, ok := r.(io.ReaderAt)
		require.True(t, ok)
		buf := make([]byte, 4096)
		_, err = at.ReadAt(buf, artifactBalancedBlockSize-5)
		require.NoError(t, err)
		require.Equal(t, data[artifactBalancedBlockSize-5:artifactBalancedBlockSize-5+4096], buf)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data, got)
		require.NoError(t, r.Close())
		require.NoError(t, st.Delete(res.NewPath))
	}
	foregroundArtifactActivity.mu.Lock()
	active := foregroundArtifactActivity.active
	foregroundArtifactActivity.mu.Unlock()
	require.Zero(t, active)
}

func TestCompressionPriorityReaderCancellation(t *testing.T) {
	done := foregroundArtifactActivity.begin()
	defer done()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := &compressionPriorityReader{ctx: ctx, source: bytes.NewReader([]byte("payload")), quantum: 4}
	n, err := r.Read(make([]byte, 4))
	require.Zero(t, n)
	require.ErrorIs(t, err, context.Canceled)
}
