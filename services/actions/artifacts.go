// Copyright 2025 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"errors"
	"io"
	"net/http"
	"strings"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/httplib"
	"gitea.dev/modules/log"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/storage"
	"gitea.dev/modules/zstd"
	"gitea.dev/services/context"
)

// IsArtifactV4 detects whether the artifact is likely from v4.
// V4 backend stores the files as a single combined zip file per artifact, and ensures ContentEncoding contains a slash
// (otherwise this uses application/zip instead of the custom mime type), which is not the case for the old backend.
func IsArtifactV4(art *actions_model.ActionArtifact) bool {
	return strings.Contains(art.ContentEncodingOrType, "/")
}

// OpenArtifactReader opens an artifact for random access, including ranges and ZIP previews.
func OpenArtifactReader(st storage.ObjectStorage, art *actions_model.ActionArtifact) (io.ReadSeekCloser, error) {
	obj, err := st.Open(art.StoragePath)
	if err != nil || !art.IsZstdSeekable() {
		return obj, err
	}
	reader, err := zstd.NewSeekableReader(obj, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxWindow(4*1024*1024))
	if err != nil {
		_ = obj.Close()
		return nil, err
	}
	return reader, nil
}

type artifactStream struct {
	io.ReadCloser
	object io.Closer
}

func (r artifactStream) Close() error {
	return errors.Join(r.ReadCloser.Close(), r.object.Close())
}

// OpenArtifactStream uses the regular Zstandard decoder to avoid a storage request per frame.
func OpenArtifactStream(st storage.ObjectStorage, art *actions_model.ActionArtifact) (io.ReadCloser, error) {
	obj, err := st.Open(art.StoragePath)
	if err != nil || !art.IsZstdSeekable() {
		return obj, err
	}
	reader, err := zstd.NewReader(obj, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxWindow(4*1024*1024))
	if err != nil {
		_ = obj.Close()
		return nil, err
	}
	return artifactStream{reader, obj}, nil
}

func ServeCompressedArtifact(ctx *context.Base, st storage.ObjectStorage, art *actions_model.ActionArtifact, opts httplib.ServeHeaderOptions) error {
	size := art.FileSize
	var reader io.ReadCloser
	if ctx.Req.Header.Get("Range") != "" || art.FileSize == art.FileCompressedSize {
		seekable, err := OpenArtifactReader(st, art)
		if err != nil {
			return err
		}
		// A repeated CreateArtifact can reset the upload counters while the old object is still readable.
		size, err = seekable.Seek(0, io.SeekEnd)
		if err != nil {
			_ = seekable.Close()
			return err
		}
		if ctx.Req.Header.Get("Range") != "" {
			if _, err := seekable.Seek(0, io.SeekStart); err != nil {
				_ = seekable.Close()
				return err
			}
			reader = seekable
		} else {
			_ = seekable.Close()
		}
	}
	if reader == nil {
		var err error
		reader, err = OpenArtifactStream(st, art)
		if err != nil {
			return err
		}
	}
	defer reader.Close()
	httplib.ServeUserContentByReader(ctx.Req, ctx.Resp, size, reader, opts)
	return nil
}

func GetArtifactV4ServeDirectURL(art *actions_model.ActionArtifact, method string) (string, error) {
	if art.IsZstdSeekable() {
		return "", storage.ErrURLNotSupported
	}
	contentType := art.ContentEncodingOrType
	u, err := storage.ActionsArtifacts.ServeDirectURL(art.StoragePath, art.ArtifactPath, method, &storage.ServeDirectOptions{ContentType: contentType})
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func DownloadArtifactV4ServeDirect(ctx *context.Base, art *actions_model.ActionArtifact) bool {
	if art.IsZstdSeekable() || !setting.Actions.ArtifactStorage.ServeDirect() {
		return false
	}
	u, err := GetArtifactV4ServeDirectURL(art, ctx.Req.Method)
	if err != nil {
		log.Error("GetArtifactV4ServeDirectURL: %v", err)
		return false
	}
	ctx.Redirect(u, http.StatusFound)
	return true
}

func DownloadArtifactV4ReadStorage(ctx *context.Base, art *actions_model.ActionArtifact) error {
	if art.IsZstdSeekable() {
		return ServeCompressedArtifact(ctx, storage.ActionsArtifacts, art, httplib.ServeHeaderOptions{
			Filename:    art.ArtifactPath,
			ContentType: art.ContentEncodingOrType,
		})
	}
	f, err := storage.ActionsArtifacts.Open(art.StoragePath)
	if err != nil {
		return err
	}
	defer f.Close()
	httplib.ServeUserContentByFile(ctx.Req, ctx.Resp, f, httplib.ServeHeaderOptions{
		Filename:    art.ArtifactPath,
		ContentType: art.ContentEncodingOrType, // v4 guarantees that the field is Content-Type
	})
	return nil
}

func DownloadArtifactV4(ctx *context.Base, art *actions_model.ActionArtifact) error {
	if DownloadArtifactV4ServeDirect(ctx, art) {
		return nil
	}
	return DownloadArtifactV4ReadStorage(ctx, art)
}
