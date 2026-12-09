// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"errors"
	"os"
	"runtime"

	"gitea.dev/modules/log"
	"gitea.dev/modules/setting"
)

// Compression scratch data is never reopened by name or published directly.
// Use Gitea's managed temporary directory, respecting APP_TEMP_PATH.
// Linux supports unlinking an open file: its space is reclaimed when the
// last descriptor closes, including abrupt process exit. On other platforms,
// retain a named file for normal cleanup and existing managed startup cleanup.
func newArtifactCompressionTemp(dir string) (*os.File, func(), error) {
	f, err := os.CreateTemp(dir, "gitea-artifact-zstd-*")
	if err != nil {
		return nil, nil, err
	}
	name := f.Name()
	if runtime.GOOS == "linux" {
		if err := os.Remove(name); err == nil {
			return f, func() { _ = f.Close() }, nil
		}
		// Some mounts (e.g. network filesystems) may not support this operation.
		// The named fallback remains within the existing managed cleanup path.
	}
	return f, func() {
		_ = f.Close()
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Warn("Unable to remove compression temporary file: %v", err)
		}
	}, nil
}

func openArtifactCompressionTemp() (*os.File, func(), error) {
	dir, err := setting.AppDataTempDir("artifact-compression").MkdirAllSub("")
	if err != nil {
		return nil, nil, err
	}
	return newArtifactCompressionTemp(dir)
}
