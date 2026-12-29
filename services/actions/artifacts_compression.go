// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"uuid"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/models/db"
	"gitea.dev/modules/graceful"
	"gitea.dev/modules/log"
	"gitea.dev/modules/queue"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/storage"
	"gitea.dev/modules/zstd"
)

const minArtifactCompressSize = 512

var artifactCompressionQueue *queue.WorkerPoolQueue[artifactCompressionJob]

type artifactCompressionJob struct {
	ID          int64
	StoragePath string
	Checksum    string
}

func EnqueueArtifactCompression(ctx context.Context, art *actions_model.ActionArtifact, checksum string) {
	if artifactCompressionQueue == nil || !setting.Actions.ArtifactStorageCompression.IsEnabled() ||
		!artifactCompressionEligible(ctx, art) {
		return
	}
	if err := artifactCompressionQueue.Push(artifactCompressionJob{art.ID, art.StoragePath, checksum}); err != nil && !errors.Is(err, queue.ErrAlreadyInQueue) {
		log.Error("Queue artifact %d compression: %v", art.ID, err)
	}
}

func artifactCompressionQueueHandler(jobs ...artifactCompressionJob) []artifactCompressionJob {
	ctx := graceful.GetManager().ShutdownContext()
	for i, job := range jobs {
		if ctx.Err() != nil {
			return jobs[i:]
		}
		if err := compressFinalizedArtifact(ctx, storage.ActionsArtifacts, job, setting.Actions.ArtifactStorageCompression); err != nil {
			if ctx.Err() != nil {
				return jobs[i:]
			}
			log.Error("Compress artifact %d: %v", job.ID, err)
		}
	}
	return nil
}

func artifactCompressionEligible(ctx context.Context, art *actions_model.ActionArtifact) bool {
	return art.Status == actions_model.ArtifactStatusUploadConfirmed &&
		art.StoragePath != "" && art.StorageEncoding == "" &&
		art.ContentEncodingOrType != actions_model.ContentEncodingV3Gzip &&
		art.FileSize >= minArtifactCompressSize && art.FileSize >= setting.Config().Actions.ArtifactStorageCompressionMinSize.Value(ctx)
}

// readAtBySeeker allows ZIP inspection on storage objects without ReaderAt.
type artifactReadAtBySeeker struct{ io.ReadSeeker }

func (r artifactReadAtBySeeker) ReadAt(p []byte, off int64) (int, error) {
	if _, err := r.Seek(off, io.SeekStart); err != nil {
		return 0, err
	}
	n, err := io.ReadFull(r, p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.EOF
	}
	return n, err
}

func artifactCompressionInput(obj storage.Object, size int64) (io.Reader, bool, error) {
	buffered := bufio.NewReader(obj)
	head, err := buffered.Peek(minArtifactCompressSize)
	if err != nil {
		return nil, false, err
	}
	if bytes.HasPrefix(head, []byte("PK\x03\x04")) || bytes.HasPrefix(head, []byte("PK\x05\x06")) {
		var at io.ReaderAt = artifactReadAtBySeeker{obj}
		if readerAt, ok := obj.(io.ReaderAt); ok {
			at = readerAt
		}
		archive, err := zip.NewReader(at, size)
		if errors.Is(err, zip.ErrFormat) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		// Mixed archives are skipped too: compress only ZIPs whose entries are stored.
		for _, entry := range archive.File {
			if entry.Method != zip.Store {
				return nil, false, nil
			}
		}
		if _, err = obj.Seek(0, io.SeekStart); err != nil {
			return nil, false, err
		}
		return obj, true, nil
	}
	switch http.DetectContentType(head) {
	case "application/x-gzip", "application/zip", "application/x-rar-compressed",
		"image/png", "image/jpeg", "image/gif", "image/webp", "video/mp4", "application/ogg":
		return nil, false, nil
	}
	for _, magic := range []string{"\x1f\x8b", "\x28\xb5\x2f\xfd", "\xfd7zXZ\x00", "BZh", "7z\xbc\xaf\x27\x1c", "Rar!\x1a\x07"} {
		if bytes.HasPrefix(head, []byte(magic)) {
			return nil, false, nil
		}
	}
	return buffered, true, nil
}

type artifactContextReader struct {
	ctx context.Context
	io.Reader
}

func (r artifactContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

var errArtifactCompressionNotSmaller = errors.New("compressed artifact does not save enough space")

type artifactCompressionOutput struct {
	io.Writer
	remaining int64
}

func (w *artifactCompressionOutput) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining {
		return 0, errArtifactCompressionNotSmaller
	}
	n, err := w.Writer.Write(p)
	w.remaining -= int64(n)
	return n, err
}

func compressFinalizedArtifact(ctx context.Context, st storage.ObjectStorage, job artifactCompressionJob, policy setting.ArtifactCompressionPolicy) error {
	if !policy.IsEnabled() {
		return nil
	}
	art, exists, err := db.GetByID[actions_model.ActionArtifact](ctx, job.ID)
	if err != nil || !exists {
		return err
	}
	if art.StoragePath != job.StoragePath || !artifactCompressionEligible(ctx, art) {
		return nil
	}
	src, err := st.Open(art.StoragePath)
	if err != nil {
		return err
	}
	defer func() {
		if src != nil {
			_ = src.Close()
		}
	}()
	input, eligible, err := artifactCompressionInput(src, art.FileSize)
	if err != nil || !eligible {
		return err
	}

	tmp, err := os.CreateTemp("", "gitea-artifact-zstd-*")
	if err != nil {
		return err
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()
	// Require at least 5% and 64 bytes of savings; do not grow the temporary file beyond that.
	maxSize := art.FileSize - max(int64(64), art.FileSize/20)
	output := &artifactCompressionOutput{Writer: tmp, remaining: maxSize}
	blockSize, windowSize, level := 512*1024, 1024*1024, zstd.SpeedDefault
	if policy == setting.ArtifactCompressionMaximum {
		blockSize, windowSize, level = 1024*1024, 4*1024*1024, zstd.SpeedBestCompression
	}
	encoder, err := zstd.NewSeekableWriter(output, blockSize, zstd.WithEncoderLevel(level), zstd.WithWindowSize(windowSize), zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true))
	if err != nil {
		return err
	}
	digest := sha256.New()
	n, copyErr := io.Copy(encoder, io.TeeReader(artifactContextReader{ctx, io.LimitReader(input, art.FileSize+1)}, digest))
	if err = errors.Join(copyErr, encoder.Close()); errors.Is(err, errArtifactCompressionNotSmaller) {
		return nil
	} else if err != nil {
		return err
	}
	if n != art.FileSize {
		return fmt.Errorf("artifact size changed: read %d, expected %d", n, art.FileSize)
	}
	if job.Checksum != "" && strings.HasPrefix(job.Checksum, "sha256:") && job.Checksum != "sha256:"+hex.EncodeToString(digest.Sum(nil)) {
		return errors.New("artifact checksum changed after finalization")
	}
	if err = src.Close(); err != nil {
		return err
	}
	src = nil
	size := maxSize - output.remaining
	newPath := art.StoragePath + "." + uuid.New().String() + ".zst"
	written, err := st.Save(newPath, artifactContextReader{ctx, io.NewSectionReader(tmp, 0, size)}, size)
	if err != nil || written != size {
		_ = st.Delete(newPath)
		if err != nil {
			return err
		}
		return errors.New("compressed artifact stored size mismatch")
	}
	if err = verifyCompressedArtifact(ctx, st, newPath, art.FileSize, digest.Sum(nil)); err != nil {
		_ = st.Delete(newPath)
		return err
	}
	if err = ctx.Err(); err != nil {
		_ = st.Delete(newPath)
		return err
	}
	published, err := actions_model.PublishArtifactCompression(ctx, art, newPath, size)
	if err != nil {
		// The original object remains available on an update error.
		return err
	}
	if !published {
		return st.Delete(newPath)
	}
	if err := st.Delete(art.StoragePath); err != nil {
		log.Warn("Delete original artifact %d: %v", art.ID, err)
	}
	return nil
}

func verifyCompressedArtifact(ctx context.Context, st storage.ObjectStorage, path string, size int64, expectedHash []byte) error {
	art := &actions_model.ActionArtifact{StoragePath: path, StorageEncoding: actions_model.StorageEncodingZstdSeekable}
	// Validate the seek table, then verify all decoded bytes via one sequential stream.
	seekable, err := OpenArtifactReader(st, art)
	if err != nil {
		return err
	}
	decodedSize, err := seekable.Seek(0, io.SeekEnd)
	if err = errors.Join(err, seekable.Close()); err != nil {
		return err
	}
	if decodedSize != size {
		return errors.New("compressed artifact seek table size mismatch")
	}
	reader, err := OpenArtifactStream(st, art)
	if err != nil {
		return err
	}
	defer reader.Close()
	digest := sha256.New()
	n, err := io.Copy(digest, artifactContextReader{ctx, io.LimitReader(reader, size+1)})
	if err != nil {
		return err
	}
	if n != size || !bytes.Equal(expectedHash, digest.Sum(nil)) {
		return errors.New("compressed artifact round-trip mismatch")
	}
	return nil
}
