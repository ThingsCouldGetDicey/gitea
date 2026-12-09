// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package actions

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/storage"
	"gitea.dev/modules/test"

	"github.com/stretchr/testify/require"
)

func TestArtifactS3ChecksumReadback(t *testing.T) {
	endpoint := test.ExternalServiceHTTP(t, "TEST_S3_ENDPOINT", "s3:9000")
	target, err := url.Parse("http://" + endpoint)
	require.NoError(t, err)
	var gets, heads atomic.Int64
	var suppressReceipt atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(resp *http.Response) error {
		if suppressReceipt.Load() && resp.Request.Method == http.MethodPut {
			resp.Header.Del("x-amz-checksum-sha256")
		}
		return nil
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets.Add(1)
		}
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	defer srv.Close()
	st, err := storage.NewStorage(setting.S3StorageType, &setting.Storage{S3Config: setting.S3StorageConfig{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "gitea", Location: "us-east-1", BucketLookUpType: "path", AccessKeyID: "123456", SecretAccessKey: "12345678", BasePath: "checksum-artifact-readback"}})
	require.NoError(t, err)
	data := bytes.Repeat([]byte("check artifact decoded bytes against original SHA-256\n"), 90000)
	art := &actions_model.ActionArtifact{StoragePath: "candidate-source", FileSize: int64(len(data))}
	for _, tc := range []struct {
		name             string
		enabled, missing bool
	}{{"baseline", false, false}, {"verified", true, false}, {"missing-proof", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompressionS3Checksum, tc.enabled)()
			suppressReceipt.Store(tc.missing)
			gets.Store(0)
			heads.Store(0)
			res, err := CompressArtifactFromReader(t.Context(), st, art, setting.ArtifactCompressionAdaptive, func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }, "")
			require.NoError(t, err)
			require.True(t, res.Compressed)
			defer func() { require.NoError(t, st.Delete(res.NewPath)) }()
			actualGET := gets.Load()
			actualHEAD := heads.Load()
			t.Logf("verification GETs=%d HEADs=%d encoded=%d decoded=%d", actualGET, actualHEAD, res.StoredSize, len(data))
			if tc.enabled && !tc.missing {
				require.Zero(t, actualGET)
				require.Positive(t, actualHEAD)
			} else {
				require.Positive(t, actualGET)
			}
			r, err := storage.OpenSeekable(st, res.NewPath)
			require.NoError(t, err)
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			require.Equal(t, data, got)
		})
	}
}
