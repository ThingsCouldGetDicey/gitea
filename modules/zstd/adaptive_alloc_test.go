// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package zstd

import (
	"bytes"
	"crypto/sha256"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func adaptiveAllocationFixtures() map[string][]byte {
	const size = 8 * 1024 * 1024
	random := make([]byte, size)
	rng := rand.NewChaCha8([32]byte{72})
	_, _ = rng.Read(random)
	marginal := append([]byte(nil), random...)
	// Repeated 64 KiB of each 512 KiB block exercises the secondary attempt band.
	for off := 0; off < size; off += 512 * 1024 {
		copy(marginal[off+448*1024:off+512*1024], marginal[off:off+64*1024])
	}
	text := bytes.Repeat([]byte("deterministic report source line status ok\n"), size/42+1)[:size]
	return map[string][]byte{"text": text, "random": random, "marginal": marginal}
}

func TestAdaptiveAllocationEncoding(t *testing.T) {
	for name, data := range adaptiveAllocationFixtures() {
		t.Run(name, func(t *testing.T) {
			for _, small := range []int{512 * 1024, 128 * 1024} {
				var dst bytes.Buffer
				n, err := CopyAdaptiveSizedSeekable(&dst, bytes.NewReader(data), 512*1024, small)
				require.NoError(t, err)
				require.EqualValues(t, len(data), n)
				t.Logf("small=%d encoded=%d sha256=%x", small, dst.Len(), sha256.Sum256(dst.Bytes()))
				r, err := NewSeekableReader(bytes.NewReader(dst.Bytes()), WithDecoderConcurrency(1))
				require.NoError(t, err)
				actual, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				require.Equal(t, data, actual)
			}
		})
	}
}

func BenchmarkAdaptiveAllocation(b *testing.B) {
	fixtures := adaptiveAllocationFixtures()
	for _, name := range []string{"text", "random", "marginal"} {
		data := fixtures[name]
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				n, err := CopyAdaptiveSeekable(io.Discard, bytes.NewReader(data), 512*1024)
				if err != nil || n != int64(len(data)) {
					b.Fatalf("encode failed: %d %v", n, err)
				}
			}
		})
	}
}
