// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT
package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"gitea.dev/modules/setting"

	"github.com/stretchr/testify/require"
)

func TestS3ChecksumReceipts(t *testing.T) {
	data := []byte("checksum receipt test payload")
	digest := sha256.Sum256(data)
	expected := base64.StdEncoding.EncodeToString(digest[:])
	wrong := sha256.Sum256([]byte("different data"))
	wrongText := base64.StdEncoding.EncodeToString(wrong[:])
	for _, tc := range []struct {
		name, put, head, etag, mode string
		verified, failed            bool
	}{
		{"matching", expected, expected, "same", "", true, false},
		{"missing-put", "", expected, "same", "", false, false},
		{"missing-head", expected, "", "same", "", false, false},
		{"different-put", wrongText, expected, "same", "", false, true},
		{"different-head", expected, wrongText, "same", "", false, true},
		{"replacement", expected, expected, "changed", "", false, true},
		{"composite", expected, expected, "same", "COMPOSITE", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/gitea/" || r.URL.Path == "/gitea" {
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodPut {
					if r.Header.Get("x-amz-checksum-sha256") != expected {
						http.Error(w, "wrong checksum header", http.StatusBadRequest)
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("ETag", `"same"`)
					if tc.put != "" {
						w.Header().Set("x-amz-checksum-sha256", tc.put)
					}
				} else if r.Method == http.MethodHead {
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
					w.Header().Set("ETag", `"`+tc.etag+`"`)
					if tc.head != "" {
						w.Header().Set("x-amz-checksum-sha256", tc.head)
					}
					if tc.mode != "" {
						w.Header().Set("x-amz-checksum-type", tc.mode)
					}
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()
			st, err := NewStorage(setting.S3StorageType, &setting.Storage{S3Config: setting.S3StorageConfig{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "gitea", Location: "us-east-1", BucketLookUpType: "path", AccessKeyID: "test-fixture", SecretAccessKey: "test-fixture"}})
			require.NoError(t, err)
			s3, ok := st.(*S3Storage)
			require.True(t, ok)
			_, verified, err := s3.SaveWithSHA256(t.Context(), "object", bytes.NewReader(data), int64(len(data)), digest)
			require.Equal(t, tc.verified, verified)
			if tc.failed {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestS3ChecksumServerValidation(t *testing.T) {
	st, err := NewStorage(setting.S3StorageType, prepareS3StorageConfig(t, "checksum-qualification"))
	require.NoError(t, err)
	s3, ok := st.(*S3Storage)
	require.True(t, ok)
	data := bytes.Repeat([]byte("actual backend checksum qualification\n"), 20000)
	digest := sha256.Sum256(data)
	const good, bad = "good", "bad"
	defer func() { _ = st.Delete(good); _ = st.Delete(bad) }()
	n, verified, err := s3.SaveWithSHA256(t.Context(), good, bytes.NewReader(data), int64(len(data)), digest)
	require.NoError(t, err)
	require.True(t, verified)
	require.EqualValues(t, len(data), n)
	r, err := st.Open(good)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, data, got)
	digest[0] ^= 0xff
	_, verified, err = s3.SaveWithSHA256(t.Context(), bad, bytes.NewReader(data), int64(len(data)), digest)
	require.Error(t, err)
	require.False(t, verified)
	_, err = st.Stat(bad)
	require.Error(t, err)
}
