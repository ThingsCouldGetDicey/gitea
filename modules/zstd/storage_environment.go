// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package zstd

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	seekable "github.com/SaveTheRbtz/zstd-seekable-format-go/pkg"
)

const (
	storageMetadataReadSize = 8 * 1024
	storageMaxSeekTableSize = 8 * 1024 * 1024
	storageFooterSize       = 9
)

// storageReadEnvironment combines the usual footer and seek-table reads and
// preserves contiguous reads on backends that expose only a ReadSeeker.
// StorageReader serializes all accesses, including Close.
type storageReadEnvironment struct {
	source             io.ReadSeeker
	size, pos, dataEnd int64
	tail               []byte
	metadataReadSize   int
}

func (e *storageReadEnvironment) readAt(p []byte, off int64) error {
	if off < 0 || off > e.size || int64(len(p)) > e.size-off {
		return io.ErrUnexpectedEOF
	}
	if r, ok := e.source.(io.ReaderAt); ok {
		n, err := r.ReadAt(p, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n != len(p) {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	if off != e.pos {
		pos, err := e.source.Seek(off, io.SeekStart)
		if err != nil {
			return err
		}
		if pos != off {
			return errors.New("storage seek returned wrong offset")
		}
		e.pos = pos
	}
	n, err := io.ReadFull(e.source, p)
	e.pos += int64(n)
	return err
}

func (e *storageReadEnvironment) ReadFooter() ([]byte, error) {
	size, err := e.source.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	if size < storageFooterSize {
		return nil, io.ErrUnexpectedEOF
	}
	e.size, e.pos = size, size
	e.tail = make([]byte, min(size, int64(e.metadataReadSize)))
	if err := e.readAt(e.tail, size-int64(len(e.tail))); err != nil {
		return nil, err
	}
	return e.tail[len(e.tail)-storageFooterSize:], nil
}

func (e *storageReadEnvironment) ReadSkipFrame(offset int64) ([]byte, error) {
	if offset < storageFooterSize || offset > e.size || offset > storageMaxSeekTableSize {
		return nil, fmt.Errorf("storage seek table size %d exceeds supported bounds", offset)
	}
	e.dataEnd = e.size - offset
	if offset <= int64(len(e.tail)) {
		return e.tail[int64(len(e.tail))-offset:], nil
	}
	table := make([]byte, offset)
	if err := e.readAt(table, e.dataEnd); err != nil {
		return nil, err
	}
	if !bytes.Equal(table[len(table)-storageFooterSize:], e.tail[len(e.tail)-storageFooterSize:]) {
		return nil, errors.New("storage seek table changed during read")
	}
	return table, nil
}

func (e *storageReadEnvironment) GetFrameByIndex(index seekable.FrameOffsetEntry) ([]byte, error) {
	if index.CompressedOffset > uint64(e.dataEnd) || uint64(index.CompressedSize) > uint64(e.dataEnd)-index.CompressedOffset || index.CompressedSize > storageMaxFrame+128*1024 {
		return nil, errors.New("storage compressed frame outside bounds")
	}
	data := make([]byte, index.CompressedSize)
	if err := e.readAt(data, int64(index.CompressedOffset)); err != nil {
		return nil, err
	}
	return data, nil
}
