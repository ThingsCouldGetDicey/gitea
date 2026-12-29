// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package v29

import (
	"testing"

	"gitea.dev/modelmigration/migrationtest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddStorageEncodingToActionArtifact(t *testing.T) {
	type ActionArtifact struct {
		ID          int64
		StoragePath string
	}
	x, cleanup := migrationtest.PrepareTestEnv(t, 0, new(ActionArtifact))
	defer cleanup()
	if x == nil || t.Failed() {
		return
	}
	_, err := x.Insert(&ActionArtifact{StoragePath: "old"})
	require.NoError(t, err)
	require.NoError(t, AddStorageEncodingToActionArtifact(t.Context(), x))
	require.NoError(t, AddStorageEncodingToActionArtifact(t.Context(), x))
	var encoding string
	found, err := x.Table("action_artifact").Cols("storage_encoding").Get(&encoding)
	require.NoError(t, err)
	require.True(t, found)
	assert.Empty(t, encoding)
}
