// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArtifactCompressionTempManaged(t *testing.T) {
	f, cleanup, err := openArtifactCompressionTemp()
	require.NoError(t, err)
	defer cleanup()
	payload := bytes.Repeat([]byte("scratch"), 10000)
	_, err = f.Write(payload)
	require.NoError(t, err)
	got, err := io.ReadAll(io.NewSectionReader(f, 0, int64(len(payload))))
	require.NoError(t, err)
	require.Equal(t, payload, got)
	cleanup()
	_, err = os.Stat(f.Name())
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestArtifactCompressionTempAbruptExit(t *testing.T) {
	if dir := os.Getenv("GITEA_TEST_COMPRESSION_CRASH_DIR"); dir != "" {
		f, _, err := newArtifactCompressionTemp(dir)
		if err != nil {
			os.Exit(81)
		}
		if _, err = f.Write(bytes.Repeat([]byte("scratch"), 100000)); err != nil {
			os.Exit(82)
		}
		// Deliberately bypass deferred cleanup, just as a process crash would.
		os.Exit(73)
	}
	if runtime.GOOS != "linux" {
		t.Skip("unlink-on-open qualification requires Linux")
	}
	dir := t.TempDir()
	probe, cleanup, err := newArtifactCompressionTemp(dir)
	require.NoError(t, err)
	_, err = os.Stat(probe.Name())
	cleanup()
	if err == nil {
		t.Skip("filesystem does not support unlink-on-open")
	}
	require.ErrorIs(t, err, os.ErrNotExist)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestArtifactCompressionTempAbruptExit$")
	cmd.Env = append(os.Environ(), "TMPDIR="+t.TempDir(), "GITEA_TEST_COMPRESSION_CRASH_DIR="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, string(output))
	require.Equal(t, 73, exit.ExitCode(), string(output))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
