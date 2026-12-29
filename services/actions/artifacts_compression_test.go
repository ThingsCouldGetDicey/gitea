// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package actions

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"testing"

	actions_model "gitea.dev/models/actions"
	"gitea.dev/models/db"
	"gitea.dev/models/system"
	"gitea.dev/models/unittest"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/setting/config"
	"gitea.dev/modules/storage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func artifactTestZIP(t testing.TB, method uint16, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	f, err := w.CreateHeader(&zip.FileHeader{Name: "artifact.txt", Method: method})
	require.NoError(t, err)
	_, err = f.Write(content)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

type measuredArtifactStorage struct {
	storage.ObjectStorage
	opens, seeks, saves int
	corrupt             bool
	beforeSave          func()
}

type measuredArtifactObject struct {
	storage.Object
	seeks *int
}

func (o measuredArtifactObject) Seek(offset int64, whence int) (int64, error) {
	(*o.seeks)++
	return o.Object.Seek(offset, whence)
}

func (s *measuredArtifactStorage) Open(path string) (storage.Object, error) {
	s.opens++
	obj, err := s.ObjectStorage.Open(path)
	if err != nil {
		return nil, err
	}
	return measuredArtifactObject{obj, &s.seeks}, nil
}

func (s *measuredArtifactStorage) Save(path string, r io.Reader, size int64) (int64, error) {
	s.saves++
	if s.beforeSave != nil {
		s.beforeSave()
	}
	if s.corrupt {
		data, err := io.ReadAll(r)
		if err != nil {
			return 0, err
		}
		data[0] ^= 1
		r = bytes.NewReader(data)
	}
	return s.ObjectStorage.Save(path, r, size)
}

func setArtifactCompressionMinimumForTest(t testing.TB, size int64) func() {
	t.Helper()
	cfg := setting.Config().Actions.ArtifactStorageCompressionMinSize
	config.GetDynGetter().InvalidateCache()
	previous := cfg.Value(t.Context())
	setSize := func(minimum int64) {
		require.NoError(t, system.SetSettings(t.Context(), map[string]string{cfg.DynKey(): strconv.FormatInt(minimum, 10)}))
		config.GetDynGetter().InvalidateCache()
		require.Equal(t, minimum, cfg.Value(t.Context()))
	}
	setSize(size)
	return func() { setSize(previous) }
}

func TestArtifactCompressionEligibility(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	for _, threshold := range []int64{100 * 1000 * 1000, 1000 * 1000 * 1000} {
		t.Run(strconv.FormatInt(threshold, 10), func(t *testing.T) {
			defer setArtifactCompressionMinimumForTest(t, threshold)()
			art := &actions_model.ActionArtifact{StoragePath: "artifact", Status: actions_model.ArtifactStatusUploadConfirmed}
			for _, size := range []int64{threshold - 1, threshold, threshold + 1, 2 * 1000 * 1000 * 1000} {
				art.FileSize = size
				assert.Equal(t, size >= threshold, artifactCompressionEligible(t.Context(), art), "size %d", size)
			}
		})
	}
}

func TestCompressFinalizedArtifact(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	defer setArtifactCompressionMinimumForTest(t, 512)()
	raw := []byte(strings.Repeat("compressible log and text payload\n", 70000))
	random := make([]byte, 64*1024)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range random {
		random[i] = byte(rng.Uint32())
	}
	storedZIP := artifactTestZIP(t, zip.Store, raw)
	deflatedZIP := artifactTestZIP(t, zip.Deflate, raw)
	for _, tc := range []struct {
		name                                string
		data                                []byte
		policy                              setting.ArtifactCompressionPolicy
		encoding                            string
		compressed, corrupt, stale, expired bool
	}{
		{"disabled", raw, setting.ArtifactCompressionNone, "", false, false, false, false},
		{"balanced", raw, setting.ArtifactCompressionBalanced, "", true, false, false, false},
		{"maximum", raw, setting.ArtifactCompressionMaximum, "", true, false, false, false},
		{"stored ZIP", storedZIP, setting.ArtifactCompressionBalanced, actions_model.ContentTypeZip, true, false, false, false},
		{"deflated ZIP", deflatedZIP, setting.ArtifactCompressionBalanced, actions_model.ContentTypeZip, false, false, false, false},
		{"gzip", raw, setting.ArtifactCompressionBalanced, actions_model.ContentEncodingV3Gzip, false, false, false, false},
		{"incompressible", random, setting.ArtifactCompressionBalanced, "", false, false, false, false},
		{"tiny", []byte("tiny"), setting.ArtifactCompressionBalanced, "", false, false, false, false},
		{"corrupt candidate", raw, setting.ArtifactCompressionBalanced, "", false, true, false, false},
		{"stale path", raw, setting.ArtifactCompressionBalanced, "", false, false, true, false},
		{"expired during compression", raw, setting.ArtifactCompressionBalanced, "", false, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := storage.NewStorage(setting.LocalStorageType, &setting.Storage{Path: t.TempDir()})
			require.NoError(t, err)
			art := &actions_model.ActionArtifact{RunID: 999, ArtifactName: tc.name, ArtifactPath: "artifact.txt", StoragePath: "original", FileSize: int64(len(tc.data)), FileCompressedSize: int64(len(tc.data)), ContentEncodingOrType: tc.encoding, Status: actions_model.ArtifactStatusUploadConfirmed}
			require.NoError(t, db.Insert(t.Context(), art))
			_, err = st.Save(art.StoragePath, bytes.NewReader(tc.data), art.FileSize)
			require.NoError(t, err)
			measured := &measuredArtifactStorage{ObjectStorage: st, corrupt: tc.corrupt}
			if tc.expired {
				measured.beforeSave = func() {
					require.NoError(t, actions_model.SetArtifactExpired(t.Context(), art.ID))
				}
			}
			job := artifactCompressionJob{ID: art.ID, StoragePath: art.StoragePath, Checksum: fmt.Sprintf("sha256:%x", sha256.Sum256(tc.data))}
			if tc.stale {
				job.StoragePath = "replaced"
			}
			err = compressFinalizedArtifact(t.Context(), measured, job, tc.policy)
			if tc.corrupt {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			current := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: art.ID})
			assert.Equal(t, tc.compressed, current.IsZstdSeekable())
			if !tc.compressed {
				assert.Equal(t, art.StoragePath, current.StoragePath)
				assert.Equal(t, art.FileCompressedSize, current.FileCompressedSize)
				if !tc.corrupt && !tc.expired {
					assert.Zero(t, measured.saves)
				}
				_, err := st.Stat(art.StoragePath)
				require.NoError(t, err)
				return
			}
			assert.Less(t, current.FileCompressedSize, art.FileSize)
			assert.Equal(t, art.FileSize, current.FileSize)
			_, err = st.Stat(art.StoragePath)
			require.Error(t, err)
			_, err = GetArtifactV4ServeDirectURL(current, http.MethodGet)
			require.ErrorIs(t, err, storage.ErrURLNotSupported)
			// A full read requires no storage seeks, even across multiple Zstandard frames.
			measured.opens, measured.seeks = 0, 0
			stream, err := OpenArtifactStream(measured, current)
			require.NoError(t, err)
			result, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.NoError(t, stream.Close())
			assert.Equal(t, tc.data, result)
			assert.Equal(t, 1, measured.opens)
			assert.Zero(t, measured.seeks)
			reader, err := OpenArtifactReader(measured, current)
			require.NoError(t, err)
			defer reader.Close()
			off := int64(len(tc.data) / 2)
			_, err = reader.Seek(off, io.SeekStart)
			require.NoError(t, err)
			part := make([]byte, 128)
			_, err = io.ReadFull(reader, part)
			require.NoError(t, err)
			assert.Equal(t, tc.data[off:off+128], part)
			// Re-delivery of the same job is a no-op.
			measured.saves = 0
			require.NoError(t, compressFinalizedArtifact(t.Context(), measured, job, tc.policy))
			assert.Zero(t, measured.saves)
		})
	}
}

func TestPublishArtifactCompressionStale(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	art := &actions_model.ActionArtifact{RunID: 999, ArtifactName: "stale", ArtifactPath: "test", StoragePath: "old", FileSize: 1024, FileCompressedSize: 1024, Status: actions_model.ArtifactStatusUploadConfirmed}
	require.NoError(t, db.Insert(t.Context(), art))
	changed := *art
	changed.StoragePath = "replacement"
	require.NoError(t, actions_model.UpdateArtifact(t.Context(), &changed, "storage_path"))
	published, err := actions_model.PublishArtifactCompression(t.Context(), art, "compressed", 64)
	require.NoError(t, err)
	assert.False(t, published)
	assert.Equal(t, "replacement", unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: art.ID}).StoragePath)
}

// Benchmark the production compression worker, including storage verification and publication.
func BenchmarkArtifactCompression(b *testing.B) {
	raw := []byte(strings.Repeat("artifact log entry with repeatable text and data\n", 20000))
	block := make([]byte, 64*1024)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range block {
		block[i] = byte(rng.Uint32())
	}
	binaryData := bytes.Repeat(block, 8)
	for _, input := range []struct {
		name string
		data []byte
	}{
		{"text", raw}, {"binary", binaryData}, {"stored-zip", artifactTestZIP(b, zip.Store, raw)}, {"deflated-zip", artifactTestZIP(b, zip.Deflate, raw)},
	} {
		for _, policy := range []setting.ArtifactCompressionPolicy{setting.ArtifactCompressionBalanced, setting.ArtifactCompressionMaximum} {
			b.Run(input.name+"/"+string(policy), func(b *testing.B) {
				require.NoError(b, unittest.PrepareTestDatabase())
				defer setArtifactCompressionMinimumForTest(b, 512)()
				st, err := storage.NewStorage(setting.LocalStorageType, &setting.Storage{Path: b.TempDir()})
				require.NoError(b, err)
				b.SetBytes(int64(len(input.data)))
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					art := &actions_model.ActionArtifact{RunID: 999, ArtifactName: strconv.Itoa(i), ArtifactPath: "test", StoragePath: fmt.Sprintf("raw-%d", i), FileSize: int64(len(input.data)), FileCompressedSize: int64(len(input.data)), Status: actions_model.ArtifactStatusUploadConfirmed}
					require.NoError(b, db.Insert(b.Context(), art))
					_, err := st.Save(art.StoragePath, bytes.NewReader(input.data), art.FileSize)
					require.NoError(b, err)
					b.StartTimer()
					require.NoError(b, compressFinalizedArtifact(b.Context(), st, artifactCompressionJob{ID: art.ID, StoragePath: art.StoragePath}, policy))
				}
			})
		}
	}
}
