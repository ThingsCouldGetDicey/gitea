// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package storage

import (
	"fmt"
	"io"
	"strings"

	"gitea.dev/modules/zstd"
)

// OpenSeekable opens a known immutable seekable Zstandard object as logical
// uncompressed bytes. Stored bytes and direct URLs remain unchanged.
func OpenSeekable(st ObjectStorage, path string) (io.ReadSeekCloser, error) {
	return openSeekable(st, path, false)
}

// OpenVersionedSeekable may share decoded frames across authorized opens of
// a published immutable object. Currently only Azure has a pinned ETag on
// its open object; other backends retain the per-reader cache.
func OpenVersionedSeekable(st ObjectStorage, path string) (io.ReadSeekCloser, error) {
	return openSeekable(st, path, true)
}

func openSeekable(st ObjectStorage, path string, shared bool) (io.ReadSeekCloser, error) {
	obj, err := st.Open(path)
	if err != nil {
		return nil, err
	}
	var reader *zstd.StorageReader
	if azure, ok := obj.(*azureBlobObject); shared && ok && azure.etag != "" && azure.etag != "*" && !strings.HasPrefix(azure.etag, "W/") {
		reader, err = zstd.NewVersionedStorageReader(obj, zstd.StorageVersionKey{Backend: azure.storage, Object: azure.blobURL.Path, Version: azure.etag})
	} else {
		reader, err = zstd.NewStorageReader(obj)
	}
	if err != nil {
		_ = obj.Close()
		return nil, fmt.Errorf("open seekable object %q: %w", path, err)
	}
	return reader, nil
}
