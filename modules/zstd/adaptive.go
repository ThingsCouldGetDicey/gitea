// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"errors"
	"io"

	seekable "github.com/SaveTheRbtz/zstd-seekable-format-go/pkg"
	codec "github.com/klauspost/compress/zstd"
)

// adaptiveFrameEncoder measures each independent frame, not the first bytes of
// the object. Clearly compressible and nearly incompressible frames take the
// fast path. Only marginal frames get a second, balanced compression attempt.
// This is a speed-oriented, opt-in policy, not a maximum-ratio guarantee.
type adaptiveFrameEncoder struct{ fast, balanced *codec.Encoder }

func (e *adaptiveFrameEncoder) EncodeAll(src, dst []byte) []byte {
	start := len(dst)
	fast := e.fast.EncodeAll(src, dst)
	savings := len(src) - (len(fast) - start)
	// Try the second level only in the uncertain 1–20% savings band.
	if savings <= len(src)/100 || savings >= len(src)/5 {
		return fast
	}
	better := e.balanced.EncodeAll(src, nil)
	if len(better) < len(fast)-start {
		return append(dst, better...)
	}
	return fast
}

// CopyAdaptiveSeekable encodes bounded, independent frames into the existing
// seekable Zstandard format. The caller owns dst and src; both encoders are
// released on every exit. A failed write/read never publishes a seek table.
func CopyAdaptiveSeekable(dst io.Writer, src io.Reader, blockSize int) (int64, error) {
	if blockSize <= 0 || blockSize > storageMaxFrame {
		return 0, errors.New("invalid adaptive compression block size")
	}
	fast, err := codec.NewWriter(nil, codec.WithEncoderLevel(codec.SpeedFastest), codec.WithEncoderConcurrency(1), codec.WithWindowSize(1024*1024))
	if err != nil {
		return 0, err
	}
	defer fast.Close()
	balanced, err := codec.NewWriter(nil, codec.WithEncoderLevel(codec.SpeedDefault), codec.WithEncoderConcurrency(1), codec.WithWindowSize(1024*1024))
	if err != nil {
		return 0, err
	}
	defer balanced.Close()
	w, err := seekable.NewWriter(dst, &adaptiveFrameEncoder{fast, balanced})
	if err != nil {
		return 0, err
	}
	buf := make([]byte, blockSize)
	var total int64
	for {
		// Unlike io.ReadFull, preserve a non-EOF source error even if it
		// arrives with exactly a full frame of bytes.
		n, emptyReads := 0, 0
		var readErr error
		for n < len(buf) && readErr == nil {
			var got int
			got, readErr = src.Read(buf[n:])
			n += got
			if got == 0 && readErr == nil {
				emptyReads++
				if emptyReads >= 100 {
					return total, io.ErrNoProgress
				}
			} else {
				emptyReads = 0
			}
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return total, readErr
		}
		if n > 0 {
			written, err := w.Write(buf[:n])
			total += int64(written)
			if err != nil {
				return total, err
			}
			if written != n {
				return total, io.ErrShortWrite
			}
		}
		if readErr != nil {
			return total, w.Close()
		}
	}
}
