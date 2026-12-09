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
type adaptiveFrameEncoder struct {
	fast, balanced             *codec.Encoder
	fastBuffer, balancedBuffer []byte
	encodedSize                int
}

func (e *adaptiveFrameEncoder) EncodeAll(src, dst []byte) (encoded []byte) {
	start := len(dst)
	defer func() { e.encodedSize = len(encoded) - start }()
	// The private encoder is used only by synchronous Writer.Write below, which
	// consumes the returned frame before the next EncodeAll. Keep scratch local
	// to one stream; never use this encoder with WriteMany or share its buffers.
	reuse := dst == nil
	if reuse {
		if e.fastBuffer == nil {
			e.fastBuffer = make([]byte, 0, 256)
		}
		dst = e.fastBuffer[:0]
	}
	fast := e.fast.EncodeAll(src, dst)
	if reuse {
		e.fastBuffer = fast
	}
	savings := len(src) - (len(fast) - start)
	// Try the second level only in the uncertain 1–20% savings band.
	if savings <= len(src)/100 || savings >= len(src)/5 {
		return fast
	}
	if e.balancedBuffer == nil {
		e.balancedBuffer = make([]byte, 0, 256)
	}
	better := e.balanced.EncodeAll(src, e.balancedBuffer[:0])
	e.balancedBuffer = better
	if len(better) < len(fast)-start {
		if reuse {
			return better
		}
		return append(dst, better...)
	}
	return fast
}

// CopyAdaptiveSeekable encodes bounded, independent frames into the existing
// seekable Zstandard format. The caller owns dst and src; both encoders are
// released on every exit. A failed write/read never publishes a seek table.
func CopyAdaptiveSeekable(dst io.Writer, src io.Reader, blockSize int) (int64, error) {
	return copyAdaptiveSeekable(dst, src, blockSize, blockSize)
}

// CopyAdaptiveSizedSeekable selects the next frame size using the previous frame's compression ratio.
func CopyAdaptiveSizedSeekable(dst io.Writer, src io.Reader, blockSize, smallBlockSize int) (int64, error) {
	return copyAdaptiveSeekable(dst, src, blockSize, smallBlockSize)
}

func copyAdaptiveSeekable(dst io.Writer, src io.Reader, blockSize, smallBlockSize int) (int64, error) {
	if blockSize <= 0 || blockSize > storageMaxFrame || smallBlockSize <= 0 || smallBlockSize > blockSize {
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
	encoder := &adaptiveFrameEncoder{fast: fast, balanced: balanced}
	w, err := seekable.NewWriter(dst, encoder)
	if err != nil {
		return 0, err
	}
	buf := make([]byte, blockSize)
	frameSize := blockSize
	var total int64
	for {
		// Unlike io.ReadFull, preserve a non-EOF source error even if it
		// arrives with exactly a full frame of bytes.
		n, emptyReads := 0, 0
		var readErr error
		for n < frameSize && readErr == nil {
			var got int
			got, readErr = src.Read(buf[n:frameSize])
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
		// Hysteresis avoids oscillating at the compression-ratio boundary.
		// Smaller well-compressed frames reduce unnecessary random-read decoding.
		if smallBlockSize != blockSize {
			if encoder.encodedSize <= n/2 {
				frameSize = smallBlockSize
			} else if encoder.encodedSize > n*3/4 {
				frameSize = blockSize
			}
		}
	}
}
