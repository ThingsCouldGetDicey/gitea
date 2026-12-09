// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package storage

import (
	"fmt"
	"io"

	"gitea.dev/modules/zstd"
)

// OpenSeekable opens a known immutable seekable Zstandard object as logical
// uncompressed bytes. Stored bytes and direct URLs remain unchanged.
func OpenSeekable(st ObjectStorage, path string) (io.ReadSeekCloser, error) {
	obj, err := st.Open(path)
	if err != nil {
		return nil, err
	}
	reader, err := zstd.NewStorageReader(obj)
	if err != nil {
		_ = obj.Close()
		return nil, fmt.Errorf("open seekable object %q: %w", path, err)
	}
	return reader, nil
}
