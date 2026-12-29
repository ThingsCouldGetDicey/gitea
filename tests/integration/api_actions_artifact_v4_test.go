// Copyright 2024 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package integration

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	runnerv1 "gitea.dev/actionslib/runner/v1"
	actions_model "gitea.dev/models/actions"
	auth_model "gitea.dev/models/auth"
	repo_model "gitea.dev/models/repo"
	"gitea.dev/models/unittest"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/json"
	"gitea.dev/modules/queue"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/storage"
	api "gitea.dev/modules/structs"
	"gitea.dev/modules/test"
	"gitea.dev/modules/timeutil"
	"gitea.dev/modules/util"
	"gitea.dev/routers/api/actions"
	actions_service "gitea.dev/services/actions"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func toProtoJSON(m protoreflect.ProtoMessage) io.Reader {
	resp, _ := protojson.Marshal(m)
	buf := bytes.Buffer{}
	buf.Write(resp)
	return &buf
}

func TestActionsArtifactV4UploadSingleFile(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	table := []struct {
		name        string
		version     int32
		contentType string
		blockID     bool
		noLength    bool
		append      int
		path        string
	}{
		{
			name:    "artifact",
			version: 4,
			path:    "artifact.zip",
		},
		{
			name:    "artifact2",
			version: 4,
			blockID: true,
		},
		{
			name:     "artifact3",
			version:  4,
			noLength: true,
		},
		{
			name:     "artifact4",
			version:  4,
			blockID:  true,
			noLength: true,
		},
		{
			name:    "artifact5",
			version: 7,
			blockID: true,
		},
		{
			name:     "artifact6",
			version:  7,
			append:   2,
			noLength: true,
		},
		{
			name:     "artifact7",
			version:  7,
			append:   3,
			blockID:  true,
			noLength: true,
		},
		{
			name:    "artifact8",
			version: 7,
			append:  4,
			blockID: true,
		},
		{
			name:        "artifact9.json",
			version:     7,
			contentType: "application/json",
		},
		{
			name:        "artifact10",
			version:     7,
			contentType: "application/zip",
			path:        "artifact10.zip",
		},
		{
			name:        "artifact11.zip",
			version:     7,
			contentType: "application/zip",
			path:        "artifact11.zip",
		},
	}

	for _, entry := range table {
		t.Run(entry.name, func(t *testing.T) {
			// acquire artifact upload url
			req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
				Version:                 entry.version,
				Name:                    entry.name,
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
				MimeType:                util.Iif(entry.contentType != "", wrapperspb.String(entry.contentType), nil),
			})).AddTokenAuth(token)
			resp := MakeRequest(t, req, http.StatusOK)
			var uploadResp actions.CreateArtifactResponse
			protojson.Unmarshal(resp.Body.Bytes(), &uploadResp)
			assert.True(t, uploadResp.Ok)
			assert.Contains(t, uploadResp.SignedUploadUrl, "/twirp/github.actions.results.api.v1.ArtifactService/UploadArtifact")

			h := sha256.New()

			blocks := make([]string, 0, util.Iif(entry.blockID, entry.append+1, 0))

			// get upload url
			for i := range entry.append + 1 {
				url := uploadResp.SignedUploadUrl
				// See https://learn.microsoft.com/en-us/rest/api/storageservices/append-block
				// See https://learn.microsoft.com/en-us/rest/api/storageservices/put-block
				if entry.blockID {
					blockID := base64.RawURLEncoding.EncodeToString(fmt.Append([]byte("SOME_BIG_BLOCK_ID_"), i))
					blocks = append(blocks, blockID)
					url += "&comp=block&blockid=" + blockID
				} else {
					url += "&comp=appendBlock"
				}

				// upload artifact chunk
				body := strings.Repeat("A", 1024)
				_, _ = h.Write([]byte(body))
				var bodyReader io.Reader = strings.NewReader(body)
				if entry.noLength {
					bodyReader = io.MultiReader(bodyReader)
				}
				req = NewRequestWithBody(t, "PUT", url, bodyReader)
				MakeRequest(t, req, http.StatusCreated)
			}

			if entry.blockID && entry.append > 0 {
				// https://learn.microsoft.com/en-us/rest/api/storageservices/put-block-list
				blockListURL := uploadResp.SignedUploadUrl + "&comp=blocklist"
				// upload artifact blockList
				blockList := &actions.BlockList{
					Latest: blocks,
				}
				rawBlockList, err := xml.Marshal(blockList)
				assert.NoError(t, err)
				req = NewRequestWithBody(t, "PUT", blockListURL, bytes.NewReader(rawBlockList))
				MakeRequest(t, req, http.StatusCreated)
			}

			sha := h.Sum(nil)

			t.Logf("Create artifact confirm")

			// confirm artifact upload
			req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
				Name:                    entry.name,
				Size:                    int64(entry.append+1) * 1024,
				Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sha)),
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
			})).
				AddTokenAuth(token)
			resp = MakeRequest(t, req, http.StatusOK)
			var finalizeResp actions.FinalizeArtifactResponse
			protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp)
			assert.True(t, finalizeResp.Ok)

			artifact := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: finalizeResp.ArtifactId})
			if entry.contentType != "" {
				assert.Equal(t, entry.contentType, artifact.ContentEncodingOrType)
			} else {
				assert.Equal(t, "application/zip", artifact.ContentEncodingOrType)
			}
			if entry.path != "" {
				assert.Equal(t, entry.path, artifact.ArtifactPath)
			}
			assert.Equal(t, actions_model.ArtifactStatusUploadConfirmed, artifact.Status)
			assert.Equal(t, int64(entry.append+1)*1024, artifact.FileSize)
			assert.Equal(t, int64(entry.append+1)*1024, artifact.FileCompressedSize)
		})
	}
}

func TestActionsArtifactV4UploadSingleFileWrongChecksum(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	// acquire artifact upload url
	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
		Version:                 4,
		Name:                    "artifact-invalid-checksum",
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var uploadResp actions.CreateArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &uploadResp)
	assert.True(t, uploadResp.Ok)
	assert.Contains(t, uploadResp.SignedUploadUrl, "/twirp/github.actions.results.api.v1.ArtifactService/UploadArtifact")

	// get upload url
	url := uploadResp.SignedUploadUrl + "&comp=block"

	// upload artifact chunk
	body := strings.Repeat("B", 1024)
	req = NewRequestWithBody(t, "PUT", url, strings.NewReader(body))
	MakeRequest(t, req, http.StatusCreated)

	t.Logf("Create artifact confirm")

	sha := sha256.Sum256([]byte(strings.Repeat("A", 1024)))

	// confirm artifact upload
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
		Name:                    "artifact-invalid-checksum",
		Size:                    1024,
		Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sha[:])),
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).
		AddTokenAuth(token)
	MakeRequest(t, req, http.StatusInternalServerError)
}

func TestActionsArtifactV4UploadWhileCancellingWithRetentionDays(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)
	require.NoError(t, actions_model.UpdateTask(t.Context(), &actions_model.ActionTask{ID: 48, Status: actions_model.StatusCancelling}, "status"))

	// acquire artifact upload url
	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
		Version:                 4,
		ExpiresAt:               timestamppb.New(time.Now().Add(5 * 24 * time.Hour)),
		Name:                    "artifactWithRetentionDays",
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var uploadResp actions.CreateArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &uploadResp)
	assert.True(t, uploadResp.Ok)
	assert.Contains(t, uploadResp.SignedUploadUrl, "/twirp/github.actions.results.api.v1.ArtifactService/UploadArtifact")

	// get upload url
	url := uploadResp.SignedUploadUrl + "&comp=block"

	// upload artifact chunk
	body := strings.Repeat("A", 1024)
	req = NewRequestWithBody(t, "PUT", url, strings.NewReader(body))
	MakeRequest(t, req, http.StatusCreated)

	t.Logf("Create artifact confirm")

	sha := sha256.Sum256([]byte(body))

	// confirm artifact upload
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
		Name:                    "artifactWithRetentionDays",
		Size:                    1024,
		Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sha[:])),
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).
		AddTokenAuth(token)
	resp = MakeRequest(t, req, http.StatusOK)
	var finalizeResp actions.FinalizeArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp)
	assert.True(t, finalizeResp.Ok)
}

func TestActionsArtifactV4UploadSingleFileWithPotentialHarmfulBlockID(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	// acquire artifact upload url
	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
		Version:                 4,
		Name:                    "artifactWithPotentialHarmfulBlockID",
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var uploadResp actions.CreateArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &uploadResp)
	assert.True(t, uploadResp.Ok)
	assert.Contains(t, uploadResp.SignedUploadUrl, "/twirp/github.actions.results.api.v1.ArtifactService/UploadArtifact")

	// get upload urls
	url := uploadResp.SignedUploadUrl + "&comp=block&blockid=%2f..%2fmyfile"
	blockListURL := uploadResp.SignedUploadUrl + "&comp=blocklist"

	// upload artifact chunk
	body := strings.Repeat("A", 1024)
	req = NewRequestWithBody(t, "PUT", url, strings.NewReader(body))
	MakeRequest(t, req, http.StatusCreated)

	// verify that the exploit didn't work
	_, err = storage.Actions.Stat("myfile")
	assert.Error(t, err)

	// upload artifact blockList
	blockList := &actions.BlockList{
		Latest: []string{
			"/../myfile",
		},
	}
	rawBlockList, err := xml.Marshal(blockList)
	assert.NoError(t, err)
	req = NewRequestWithBody(t, "PUT", blockListURL, bytes.NewReader(rawBlockList))
	MakeRequest(t, req, http.StatusCreated)

	t.Logf("Create artifact confirm")

	sha := sha256.Sum256([]byte(body))

	// confirm artifact upload
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
		Name:                    "artifactWithPotentialHarmfulBlockID",
		Size:                    1024,
		Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sha[:])),
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).
		AddTokenAuth(token)
	resp = MakeRequest(t, req, http.StatusOK)
	var finalizeResp actions.FinalizeArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp)
	assert.True(t, finalizeResp.Ok)
}

func TestActionsArtifactV4UploadSingleFileWithChunksOutOfOrder(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	table := []struct {
		name         string
		artifactName string
		serveDirect  bool
		contentType  string
	}{
		{name: "Upload-Zip", artifactName: "artifact-v4-upload", contentType: ""},
		{name: "Upload-Pdf", artifactName: "report-upload.pdf", contentType: "application/pdf"},
		{name: "Upload-Html", artifactName: "report-upload.html", contentType: "application/html"},
		{name: "ServeDirect-Zip", artifactName: "artifact-v4-upload-serve-direct", contentType: "", serveDirect: true},
		{name: "ServeDirect-Pdf", artifactName: "report-upload-serve-direct.pdf", contentType: "application/pdf", serveDirect: true},
		{name: "ServeDirect-Html", artifactName: "report-upload-serve-direct.html", contentType: "application/html", serveDirect: true},
	}

	for _, entry := range table {
		t.Run(entry.name, func(t *testing.T) {
			// Only AzureBlobStorageType supports ServeDirect Uploads
			switch setting.Actions.ArtifactStorage.Type {
			case setting.AzureBlobStorageType:
				defer test.MockVariableValue(&setting.Actions.ArtifactStorage.AzureBlobConfig.ServeDirect, entry.serveDirect)()
			default:
				if entry.serveDirect {
					t.Skip("for non-serve-direct only")
				}
			}
			// acquire artifact upload url
			req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
				Version:                 util.Iif[int32](entry.contentType != "", 7, 4),
				Name:                    entry.artifactName,
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
				MimeType:                util.Iif(entry.contentType != "", wrapperspb.String(entry.contentType), nil),
			})).AddTokenAuth(token)
			resp := MakeRequest(t, req, http.StatusOK)
			var uploadResp actions.CreateArtifactResponse
			protojson.Unmarshal(resp.Body.Bytes(), &uploadResp)
			assert.True(t, uploadResp.Ok)
			if !entry.serveDirect {
				assert.Contains(t, uploadResp.SignedUploadUrl, "/twirp/github.actions.results.api.v1.ArtifactService/UploadArtifact")
			}

			// get upload urls
			block1URL := uploadResp.SignedUploadUrl + "&comp=block&blockid=" + base64.RawURLEncoding.EncodeToString([]byte("block1"))
			block2URL := uploadResp.SignedUploadUrl + "&comp=block&blockid=" + base64.RawURLEncoding.EncodeToString([]byte("block2"))
			blockListURL := uploadResp.SignedUploadUrl + "&comp=blocklist"

			// upload artifact chunks
			bodyb := strings.Repeat("B", 1024)
			req = NewRequestWithBody(t, "PUT", block2URL, strings.NewReader(bodyb))
			if entry.serveDirect {
				req.Request.RequestURI = ""
				nresp, err := http.DefaultClient.Do(req.Request)
				require.NoError(t, err)
				nresp.Body.Close()
				require.Equal(t, http.StatusCreated, nresp.StatusCode)
			} else {
				MakeRequest(t, req, http.StatusCreated)
			}

			bodya := strings.Repeat("A", 1024)
			req = NewRequestWithBody(t, "PUT", block1URL, strings.NewReader(bodya))
			if entry.serveDirect {
				req.Request.RequestURI = ""
				nresp, err := http.DefaultClient.Do(req.Request)
				require.NoError(t, err)
				nresp.Body.Close()
				require.Equal(t, http.StatusCreated, nresp.StatusCode)
			} else {
				MakeRequest(t, req, http.StatusCreated)
			}

			// upload artifact blockList
			blockList := &actions.BlockList{
				Latest: []string{
					base64.RawURLEncoding.EncodeToString([]byte("block1")),
					base64.RawURLEncoding.EncodeToString([]byte("block2")),
				},
			}
			rawBlockList, err := xml.Marshal(blockList)
			assert.NoError(t, err)
			req = NewRequestWithBody(t, "PUT", blockListURL, bytes.NewReader(rawBlockList))
			if entry.serveDirect {
				req.Request.RequestURI = ""
				nresp, err := http.DefaultClient.Do(req.Request)
				require.NoError(t, err)
				nresp.Body.Close()
				require.Equal(t, http.StatusCreated, nresp.StatusCode)
			} else {
				MakeRequest(t, req, http.StatusCreated)
			}

			t.Logf("Create artifact confirm")

			sha := sha256.Sum256([]byte(bodya + bodyb))

			// confirm artifact upload
			req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
				Name:                    entry.artifactName,
				Size:                    2048,
				Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sha[:])),
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
			})).
				AddTokenAuth(token)
			resp = MakeRequest(t, req, http.StatusOK)
			var finalizeResp actions.FinalizeArtifactResponse
			protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp)
			assert.True(t, finalizeResp.Ok)

			artifact := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: finalizeResp.ArtifactId})
			if entry.contentType != "" {
				assert.Equal(t, entry.contentType, artifact.ContentEncodingOrType)
			} else {
				assert.Equal(t, "application/zip", artifact.ContentEncodingOrType)
			}
			assert.Equal(t, actions_model.ArtifactStatusUploadConfirmed, artifact.Status)
			assert.Equal(t, int64(2048), artifact.FileSize)
			assert.Equal(t, int64(2048), artifact.FileCompressedSize)
		})
	}
}

func TestActionsArtifactV4DownloadSingle(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	table := []struct {
		Name               string
		ArtifactName       string
		FileName           string
		ServeDirect        bool
		ContentType        string
		ContentDisposition string
	}{
		{Name: "Download-Zip", ArtifactName: "artifact-v4-download", FileName: "artifact-v4-download.zip", ContentType: "application/zip"},
		{Name: "Download-Pdf", ArtifactName: "report.pdf", FileName: "report.pdf", ContentType: "application/pdf"},
		{Name: "Download-Html", ArtifactName: "report.html", FileName: "report.html", ContentType: "application/html"},
		{Name: "ServeDirect-Zip", ArtifactName: "artifact-v4-download", FileName: "artifact-v4-download.zip", ContentType: "application/zip", ServeDirect: true},
		{Name: "ServeDirect-Pdf", ArtifactName: "report.pdf", FileName: "report.pdf", ContentType: "application/pdf", ServeDirect: true},
		{Name: "ServeDirect-Html", ArtifactName: "report.html", FileName: "report.html", ContentType: "application/html", ServeDirect: true},
	}

	for _, entry := range table {
		t.Run(entry.Name, func(t *testing.T) {
			switch setting.Actions.ArtifactStorage.Type {
			case setting.AzureBlobStorageType:
				defer test.MockVariableValue(&setting.Actions.ArtifactStorage.AzureBlobConfig.ServeDirect, entry.ServeDirect)()
			case setting.S3StorageType:
				defer test.MockVariableValue(&setting.Actions.ArtifactStorage.S3Config.ServeDirect, entry.ServeDirect)()
			default:
				if entry.ServeDirect {
					t.Skip("for non-serve-direct only")
				}
			}

			// list artifacts by name
			req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts", toProtoJSON(&actions.ListArtifactsRequest{
				NameFilter:              wrapperspb.String(entry.ArtifactName),
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
			})).AddTokenAuth(token)
			resp := MakeRequest(t, req, http.StatusOK)
			var listResp actions.ListArtifactsResponse
			require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &listResp))
			require.Len(t, listResp.Artifacts, 1)

			// list artifacts by id
			req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts", toProtoJSON(&actions.ListArtifactsRequest{
				IdFilter:                wrapperspb.Int64(listResp.Artifacts[0].DatabaseId),
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
			})).AddTokenAuth(token)
			resp = MakeRequest(t, req, http.StatusOK)
			require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &listResp))
			assert.Len(t, listResp.Artifacts, 1)

			// acquire artifact download url
			req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL", toProtoJSON(&actions.GetSignedArtifactURLRequest{
				Name:                    entry.ArtifactName,
				WorkflowRunBackendId:    "792",
				WorkflowJobRunBackendId: "193",
			})).
				AddTokenAuth(token)
			resp = MakeRequest(t, req, http.StatusOK)
			var finalizeResp actions.GetSignedArtifactURLResponse
			require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp))
			assert.NotEmpty(t, finalizeResp.SignedUrl)

			body := strings.Repeat("D", 1024)
			var contentDisposition string
			if entry.ServeDirect {
				externalReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, finalizeResp.SignedUrl, nil)
				require.NoError(t, err)
				externalResp, err := http.DefaultClient.Do(externalReq)
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, externalResp.StatusCode)
				assert.Equal(t, entry.ContentType, externalResp.Header.Get("Content-Type"))
				contentDisposition = externalResp.Header.Get("Content-Disposition")
				buf := make([]byte, 1024)
				n, err := io.ReadAtLeast(externalResp.Body, buf, len(buf))
				externalResp.Body.Close()
				require.NoError(t, err)
				assert.Equal(t, len(buf), n)
				assert.Equal(t, body, string(buf))
			} else {
				req = NewRequest(t, "GET", finalizeResp.SignedUrl)
				resp = MakeRequest(t, req, http.StatusOK)
				assert.Equal(t, entry.ContentType, resp.Header().Get("Content-Type"))
				contentDisposition = resp.Header().Get("Content-Disposition")
				assert.Equal(t, body, resp.Body.String())

				defer timeutil.MockSet(time.Now().Add(2 * time.Hour))()
				MakeRequest(t, NewRequest(t, "GET", finalizeResp.SignedUrl), http.StatusUnauthorized)
			}
			disposition, param, err := mime.ParseMediaType(contentDisposition)
			require.NoError(t, err)
			assert.Equal(t, "inline", disposition)
			assert.Equal(t, entry.FileName, param["filename"])
		})
	}
}

func TestActionsArtifactV4RunDownloadSinglePublicApi(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 4})
	user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
	session := loginUser(t, user.Name)
	token := getTokenForLoggedInUser(t, session, auth_model.AccessTokenScopeWriteRepository)

	// confirm artifact can be listed and found by name
	req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/runs/792/artifacts?name=artifact-v4-download", repo.FullName()), nil).
		AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var listResp api.ActionArtifactsResponse
	err := json.Unmarshal(resp.Body.Bytes(), &listResp)
	assert.NoError(t, err)
	assert.NotEmpty(t, listResp.Entries[0].ArchiveDownloadURL)
	assert.Equal(t, "artifact-v4-download", listResp.Entries[0].Name)

	// confirm artifact blob storage url can be retrieved
	req = NewRequestWithBody(t, "GET", listResp.Entries[0].ArchiveDownloadURL, nil).
		AddTokenAuth(token)

	resp = MakeRequest(t, req, http.StatusFound)

	// confirm artifact can be downloaded and has expected content
	req = NewRequestWithBody(t, "GET", resp.Header().Get("Location"), nil).
		AddTokenAuth(token)
	resp = MakeRequest(t, req, http.StatusOK)

	body := strings.Repeat("D", 1024)
	assert.Equal(t, body, resp.Body.String())
}

func TestActionsArtifactV4DownloadSinglePublicApi(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 4})
	user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
	session := loginUser(t, user.Name)
	token := getTokenForLoggedInUser(t, session, auth_model.AccessTokenScopeWriteRepository)

	// confirm artifact can be listed and found by name
	req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts?name=artifact-v4-download", repo.FullName()), nil).
		AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var listResp api.ActionArtifactsResponse
	err := json.Unmarshal(resp.Body.Bytes(), &listResp)
	assert.NoError(t, err)
	assert.NotEmpty(t, listResp.Entries[0].ArchiveDownloadURL)
	assert.Equal(t, "artifact-v4-download", listResp.Entries[0].Name)

	// confirm artifact blob storage url can be retrieved
	req = NewRequestWithBody(t, "GET", listResp.Entries[0].ArchiveDownloadURL, nil).
		AddTokenAuth(token)

	resp = MakeRequest(t, req, http.StatusFound)

	blobLocation := resp.Header().Get("Location")

	// confirm artifact can be downloaded without token and has expected content
	req = NewRequestWithBody(t, "GET", blobLocation, nil)
	resp = MakeRequest(t, req, http.StatusOK)
	body := strings.Repeat("D", 1024)
	assert.Equal(t, body, resp.Body.String())

	req = NewRequestWithBody(t, "GET", blobLocation, nil).AddTokenAuth(token)
	req.URL.RawQuery = ""
	notFoundResp := MakeRequest(t, req, http.StatusNotFound)

	otherRepo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 1})
	require.NotEqual(t, repo.ID, otherRepo.ID)
	for _, testCase := range []struct {
		name string
		path string
	}{
		{"other repository", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d/zip/raw", otherRepo.FullName(), listResp.Entries[0].ID)},
		{"missing artifact", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/0/zip/raw", repo.FullName())},
		{"missing repository", fmt.Sprintf("/api/v1/repos/%s/does-not-exist/actions/artifacts/%d/zip/raw", repo.OwnerName, listResp.Entries[0].ID)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			invalidResp := MakeRequest(t, NewRequestWithBody(t, "GET", testCase.path, nil), http.StatusNotFound)
			assert.Equal(t, notFoundResp.Body.String(), invalidResp.Body.String())
		})
	}
}

func TestActionsArtifactV4DownloadSinglePublicApiPrivateRepo(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 2})
	user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
	session := loginUser(t, user.Name)
	token := getTokenForLoggedInUser(t, session, auth_model.AccessTokenScopeWriteRepository)

	// confirm artifact can be listed and found by name
	req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts?name=artifact-v4-download", repo.FullName()), nil).
		AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var listResp api.ActionArtifactsResponse
	err := json.Unmarshal(resp.Body.Bytes(), &listResp)
	assert.NoError(t, err)
	assert.Equal(t, int64(23), listResp.Entries[0].ID)
	assert.NotEmpty(t, listResp.Entries[0].ArchiveDownloadURL)
	assert.Equal(t, "artifact-v4-download", listResp.Entries[0].Name)

	// confirm artifact blob storage url can be retrieved
	req = NewRequestWithBody(t, "GET", listResp.Entries[0].ArchiveDownloadURL, nil).
		AddTokenAuth(token)

	resp = MakeRequest(t, req, http.StatusFound)

	blobLocation := resp.Header().Get("Location")
	// confirm artifact can be downloaded without token and has expected content
	req = NewRequestWithBody(t, "GET", blobLocation, nil)
	resp = MakeRequest(t, req, http.StatusOK)
	body := strings.Repeat("D", 1024)
	assert.Equal(t, body, resp.Body.String())

	// confirm artifact can not be downloaded without query
	req = NewRequestWithBody(t, "GET", blobLocation, nil)
	req.URL.RawQuery = ""
	_ = MakeRequest(t, req, http.StatusNotFound)
}

func TestActionsArtifactV4ListAndGetPublicApi(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 4})
	user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
	session := loginUser(t, user.Name)
	token := getTokenForLoggedInUser(t, session, auth_model.AccessTokenScopeWriteRepository)

	// confirm artifact can be listed
	req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts", repo.FullName()), nil).
		AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var listResp api.ActionArtifactsResponse
	err := json.Unmarshal(resp.Body.Bytes(), &listResp)
	assert.NoError(t, err)

	for _, artifact := range listResp.Entries {
		assert.Contains(t, artifact.URL, fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d", repo.FullName(), artifact.ID))
		assert.Contains(t, artifact.ArchiveDownloadURL, fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d/zip", repo.FullName(), artifact.ID))
		req = NewRequestWithBody(t, "GET", artifact.URL, nil).
			AddTokenAuth(token)

		resp = MakeRequest(t, req, http.StatusOK)
		var artifactResp api.ActionArtifact
		err := json.Unmarshal(resp.Body.Bytes(), &artifactResp)
		assert.NoError(t, err)

		assert.Equal(t, artifact.ID, artifactResp.ID)
		assert.Equal(t, artifact.Name, artifactResp.Name)
		assert.Equal(t, artifact.SizeInBytes, artifactResp.SizeInBytes)
		assert.Equal(t, artifact.URL, artifactResp.URL)
		assert.Equal(t, artifact.ArchiveDownloadURL, artifactResp.ArchiveDownloadURL)
	}
}

func TestActionsArtifactV4ArtifactAccess(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		repoID     int64
		suffix     string
		statusCode int
	}{
		{"GetArtifactMismatchedRepoNotFound", 1, "", http.StatusNotFound},
		{"DownloadArtifactMismatchedRepoNotFound", 1, "/zip", http.StatusNotFound},
		{"DownloadArtifactCorrectRepoFound", 4, "/zip", http.StatusFound},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			defer prepareTestEnvActionsArtifacts(t)()

			repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: testCase.repoID})
			user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
			session := loginUser(t, user.Name)
			token := getTokenForLoggedInUser(t, session, auth_model.AccessTokenScopeWriteRepository)

			req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d%s", repo.FullName(), 22, testCase.suffix), nil).
				AddTokenAuth(token)
			MakeRequest(t, req, testCase.statusCode)
		})
	}
}

func TestActionsArtifactV4Delete(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()

	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	assert.NoError(t, err)

	// delete artifact by name
	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/DeleteArtifact", toProtoJSON(&actions.DeleteArtifactRequest{
		Name:                    "artifact-v4-download",
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).AddTokenAuth(token)
	resp := MakeRequest(t, req, http.StatusOK)
	var deleteResp actions.DeleteArtifactResponse
	protojson.Unmarshal(resp.Body.Bytes(), &deleteResp)
	assert.True(t, deleteResp.Ok)

	// confirm artifact is no longer accessible by GetSignedArtifactURL
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL", toProtoJSON(&actions.GetSignedArtifactURLRequest{
		Name:                    "artifact-v4-download",
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).
		AddTokenAuth(token)
	_ = MakeRequest(t, req, http.StatusNotFound)

	// confirm artifact is no longer enumerateable by ListArtifacts and returns length == 0 without error
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts", toProtoJSON(&actions.ListArtifactsRequest{
		NameFilter:              wrapperspb.String("artifact-v4-download"),
		WorkflowRunBackendId:    "792",
		WorkflowJobRunBackendId: "193",
	})).AddTokenAuth(token)
	resp = MakeRequest(t, req, http.StatusOK)
	var listResp actions.ListArtifactsResponse
	protojson.Unmarshal(resp.Body.Bytes(), &listResp)
	assert.Empty(t, listResp.Artifacts)
}

func TestActionsArtifactV4DeletePublicApi(t *testing.T) {
	for _, testCase := range []struct {
		scope        auth_model.AccessTokenScope
		deleteStatus int
		getStatus    int
	}{
		{auth_model.AccessTokenScopeWriteRepository, http.StatusNoContent, http.StatusNotFound},
		{auth_model.AccessTokenScopeReadRepository, http.StatusForbidden, http.StatusOK},
	} {
		t.Run(string(testCase.scope), func(t *testing.T) {
			defer prepareTestEnvActionsArtifacts(t)()

			repo := unittest.AssertExistsAndLoadBean(t, &repo_model.Repository{ID: 4})
			user := unittest.AssertExistsAndLoadBean(t, &user_model.User{ID: repo.OwnerID})
			session := loginUser(t, user.Name)
			token := getTokenForLoggedInUser(t, session, testCase.scope)

			// confirm artifacts exists
			req := NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d", repo.FullName(), 22), nil).
				AddTokenAuth(token)
			MakeRequest(t, req, http.StatusOK)

			// delete artifact by id
			req = NewRequestWithBody(t, "DELETE", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d", repo.FullName(), 22), nil).
				AddTokenAuth(token)
			MakeRequest(t, req, testCase.deleteStatus)

			req = NewRequestWithBody(t, "GET", fmt.Sprintf("/api/v1/repos/%s/actions/artifacts/%d", repo.FullName(), 22), nil).
				AddTokenAuth(token)
			MakeRequest(t, req, testCase.getStatus)
		})
	}
}

func testActionRunAttemptArtifactV4(t *testing.T, repo *repo_model.Repository, session *TestSession, runner *mockRunner) {
	req := NewRequestWithValues(t, "POST", fmt.Sprintf("/%s/%s/actions/run?workflow=%s", repo.OwnerName, repo.Name, "run-attempt-artifact.yml"), map[string]string{
		"ref": "refs/heads/main",
	})
	session.MakeRequest(t, req, http.StatusSeeOther)

	// first run
	task1 := runner.fetchTask(t)
	_, job1, run := getTaskAndJobAndRunByTaskID(t, task1.Id)
	require.NotZero(t, job1.RunAttemptID)
	taskToken1 := task1.Context.GetFields()["gitea_runtime_token"].GetStringValue()
	require.NotEmpty(t, taskToken1)
	uploadTestArtifactFileV4(t, run.ID, job1.ID, taskToken1, "artifact-attempt-1", strings.Repeat("A", 32))
	uploadTestArtifactFileV4(t, run.ID, job1.ID, taskToken1, "artifact-shared", strings.Repeat("C", 32))
	attempt1Names := listArtifactNamesForRunV4(t, run.ID, job1.ID, taskToken1)
	assert.Equal(t, []string{"artifact-attempt-1", "artifact-shared"}, attempt1Names)

	runner.execTask(t, task1, &mockTaskOutcome{result: runnerv1.Result_RESULT_SUCCESS})

	// rerun
	req = NewRequest(t, "POST", fmt.Sprintf("/%s/%s/actions/runs/%d/rerun", repo.OwnerName, repo.Name, run.ID))
	session.MakeRequest(t, req, http.StatusOK)
	task2 := runner.fetchTask(t)
	_, job2, _ := getTaskAndJobAndRunByTaskID(t, task2.Id)
	require.NotZero(t, job2.RunAttemptID)
	assert.NotEqual(t, job1.RunAttemptID, job2.RunAttemptID)
	taskToken2 := task2.Context.GetFields()["gitea_runtime_token"].GetStringValue()
	require.NotEmpty(t, taskToken2)
	uploadTestArtifactFileV4(t, run.ID, job2.ID, taskToken2, "artifact-attempt-2", strings.Repeat("B", 32))
	uploadTestArtifactFileV4(t, run.ID, job2.ID, taskToken2, "artifact-shared", strings.Repeat("D", 32))
	attempt2Names := listArtifactNamesForRunV4(t, run.ID, job2.ID, taskToken2)
	assert.Equal(t, []string{"artifact-attempt-2", "artifact-shared"}, attempt2Names)
	assert.NotContains(t, attempt2Names, "artifact-attempt-1")

	// "artifact-attempt-1" belongs to the first attempt, so the rerun token cannot access it
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL", toProtoJSON(&actions.GetSignedArtifactURLRequest{
		Name:                    "artifact-attempt-1",
		WorkflowRunBackendId:    strconv.FormatInt(run.ID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(job2.ID, 10),
	})).AddTokenAuth(taskToken2)
	MakeRequest(t, req, http.StatusNotFound)

	// the run-scoped repo API should list finalized v4 artifacts from all attempts
	req = NewRequest(t, "GET", fmt.Sprintf("/api/v1/repos/%s/%s/actions/runs/%d/artifacts", repo.OwnerName, repo.Name, run.ID))
	resp := session.MakeRequest(t, req, http.StatusOK)
	var runArtifactsResp api.ActionArtifactsResponse
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &runArtifactsResp))
	require.Len(t, runArtifactsResp.Entries, 4)
	runArtifactNames := make([]string, 0, len(runArtifactsResp.Entries))
	for _, artifact := range runArtifactsResp.Entries {
		runArtifactNames = append(runArtifactNames, artifact.Name)
	}
	assert.ElementsMatch(t, []string{"artifact-attempt-1", "artifact-shared", "artifact-attempt-2", "artifact-shared"}, runArtifactNames)

	// the result should contain 2 artifacts when query by name=artifact-shared
	req = NewRequest(t, "GET", fmt.Sprintf("/api/v1/repos/%s/%s/actions/runs/%d/artifacts?name=artifact-shared", repo.OwnerName, repo.Name, run.ID))
	resp = session.MakeRequest(t, req, http.StatusOK)
	var sharedArtifactsResp api.ActionArtifactsResponse
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &sharedArtifactsResp))
	require.Len(t, sharedArtifactsResp.Entries, 2)
	assert.Equal(t, strings.Repeat("C", 32), downloadRepoArtifactV4Content(t, session, sharedArtifactsResp.Entries[0].ArchiveDownloadURL))
	assert.Equal(t, strings.Repeat("D", 32), downloadRepoArtifactV4Content(t, session, sharedArtifactsResp.Entries[1].ArchiveDownloadURL))
}

func downloadArtifactContentV4ByTask(t *testing.T, runID, jobID int64, taskToken, artifactName string) string {
	t.Helper()

	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/GetSignedArtifactURL", toProtoJSON(&actions.GetSignedArtifactURLRequest{
		Name:                    artifactName,
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
	})).AddTokenAuth(taskToken)
	resp := MakeRequest(t, req, http.StatusOK)
	var urlResp actions.GetSignedArtifactURLResponse
	require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &urlResp))
	require.NotEmpty(t, urlResp.SignedUrl)

	return MakeRequest(t, NewRequest(t, "GET", urlResp.SignedUrl), http.StatusOK).Body.String()
}

// createTestArtifactV4 only creates the artifact record, leaving it pending until it is uploaded and finalized
func createTestArtifactV4(t *testing.T, runID, jobID int64, authToken, artifactName string) string {
	t.Helper()

	req := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{
		Version:                 4,
		Name:                    artifactName,
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
		MimeType:                wrapperspb.String("application/zip"),
	})).AddTokenAuth(authToken)
	resp := MakeRequest(t, req, http.StatusOK)
	var createResp actions.CreateArtifactResponse
	require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &createResp))
	require.True(t, createResp.Ok)
	return createResp.SignedUploadUrl
}

func uploadTestArtifactFileV4(t *testing.T, runID, jobID int64, authToken, artifactName, content string) {
	t.Helper()

	signedUploadURL := createTestArtifactV4(t, runID, jobID, authToken, artifactName)
	req := NewRequestWithBody(t, "PUT", signedUploadURL+"&comp=appendBlock", strings.NewReader(content))
	MakeRequest(t, req, http.StatusCreated)

	sum := sha256.Sum256([]byte(content))
	req = NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{
		Name:                    artifactName,
		Size:                    int64(len(content)),
		Hash:                    wrapperspb.String("sha256:" + hex.EncodeToString(sum[:])),
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
	})).AddTokenAuth(authToken)
	resp := MakeRequest(t, req, http.StatusOK)
	var finalizeResp actions.FinalizeArtifactResponse
	require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &finalizeResp))
	require.True(t, finalizeResp.Ok)
}

func listArtifactsForRunV4(t *testing.T, taskToken string, req *actions.ListArtifactsRequest) []*actions.ListArtifactsResponse_MonolithArtifact {
	t.Helper()

	httpReq := NewRequestWithBody(t, "POST", "/twirp/github.actions.results.api.v1.ArtifactService/ListArtifacts", toProtoJSON(req)).AddTokenAuth(taskToken)
	resp := MakeRequest(t, httpReq, http.StatusOK)
	var listResp actions.ListArtifactsResponse
	require.NoError(t, protojson.Unmarshal(resp.Body.Bytes(), &listResp))
	return listResp.Artifacts
}

func listArtifactNamesForRunV4(t *testing.T, runID, jobID int64, taskToken string) []string {
	t.Helper()

	artifacts := listArtifactsForRunV4(t, taskToken, &actions.ListArtifactsRequest{
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
	})

	names := make([]string, 0, len(artifacts))
	for _, item := range artifacts {
		names = append(names, item.Name)
	}
	return names
}

func listArtifactIDForRunV4(t *testing.T, runID, jobID int64, taskToken, artifactName string) int64 {
	t.Helper()

	artifacts := listArtifactsForRunV4(t, taskToken, &actions.ListArtifactsRequest{
		NameFilter:              wrapperspb.String(artifactName),
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
	})
	require.Len(t, artifacts, 1)
	return artifacts[0].DatabaseId
}

func listArtifactsByIDV4(t *testing.T, runID, jobID, artifactID int64, taskToken string) []*actions.ListArtifactsResponse_MonolithArtifact {
	t.Helper()

	return listArtifactsForRunV4(t, taskToken, &actions.ListArtifactsRequest{
		IdFilter:                wrapperspb.Int64(artifactID),
		WorkflowRunBackendId:    strconv.FormatInt(runID, 10),
		WorkflowJobRunBackendId: strconv.FormatInt(jobID, 10),
	})
}

func downloadRepoArtifactV4Content(t *testing.T, session *TestSession, archiveDownloadURL string) string {
	t.Helper()

	req := NewRequest(t, "GET", archiveDownloadURL)
	resp := session.MakeRequest(t, req, http.StatusFound)
	req = NewRequest(t, "GET", resp.Header().Get("Location"))
	resp = MakeRequest(t, req, http.StatusOK)
	return resp.Body.String()
}

func testArtifactCompressionZIP(t *testing.T, method uint16) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	f, err := zw.CreateHeader(&zip.FileHeader{Name: "report.txt", Method: method})
	require.NoError(t, err)
	_, err = io.WriteString(f, strings.Repeat("report line with useful information\n", 40000))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestActionsArtifactV4Compression(t *testing.T) {
	defer prepareTestEnvActionsArtifacts(t)()
	defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompression, setting.ArtifactCompressionBalanced)()
	if setting.Actions.ArtifactStorage.Type == setting.AzureBlobStorageType {
		defer test.MockVariableValue(&setting.Actions.ArtifactStorage.AzureBlobConfig.ServeDirect, false)()
	} else if setting.Actions.ArtifactStorage.Type == setting.S3StorageType {
		defer test.MockVariableValue(&setting.Actions.ArtifactStorage.S3Config.ServeDirect, false)()
	}
	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	require.NoError(t, err)
	const endpoint = "/twirp/github.actions.results.api.v1.ArtifactService/"
	create := func(name string) string {
		req := NewRequestWithBody(t, "POST", endpoint+"CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{Version: 4, Name: name, WorkflowRunBackendId: "792", WorkflowJobRunBackendId: "193"})).AddTokenAuth(token)
		var resp actions.CreateArtifactResponse
		require.NoError(t, protojson.Unmarshal(MakeRequest(t, req, http.StatusOK).Body.Bytes(), &resp))
		require.True(t, resp.Ok)
		return resp.SignedUploadUrl
	}
	finalize := func(name string, payload []byte) int64 {
		address := create(name)
		MakeRequest(t, NewRequestWithBody(t, "PUT", address+"&comp=appendBlock", bytes.NewReader(payload)), http.StatusCreated)
		req := NewRequestWithBody(t, "POST", endpoint+"FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{Name: name, Size: int64(len(payload)), Hash: wrapperspb.String(fmt.Sprintf("sha256:%x", sha256.Sum256(payload))), WorkflowRunBackendId: "792", WorkflowJobRunBackendId: "193"})).AddTokenAuth(token)
		var resp actions.FinalizeArtifactResponse
		require.NoError(t, protojson.Unmarshal(MakeRequest(t, req, http.StatusOK).Body.Bytes(), &resp))
		require.True(t, resp.Ok)
		return resp.ArtifactId
	}
	getURL := func(name string) string {
		req := NewRequestWithBody(t, "POST", endpoint+"GetSignedArtifactURL", toProtoJSON(&actions.GetSignedArtifactURLRequest{Name: name, WorkflowRunBackendId: "792", WorkflowJobRunBackendId: "193"})).AddTokenAuth(token)
		var resp actions.GetSignedArtifactURLResponse
		require.NoError(t, protojson.Unmarshal(MakeRequest(t, req, http.StatusOK).Body.Bytes(), &resp))
		return resp.SignedUrl
	}
	// Multiple finalized jobs must all be processed, not skipped depending on encoder timing.
	stored, deflated := testArtifactCompressionZIP(t, zip.Store), testArtifactCompressionZIP(t, zip.Deflate)
	admin := loginUser(t, "user1")
	thresholdKey := setting.Config().Actions.ArtifactStorageCompressionMinSize.DynKey()
	setThreshold := func(size int) {
		t.Helper()
		req := NewRequestWithValues(t, "POST", "/-/admin/config", map[string]string{"key": thresholdKey, "value": strconv.Itoa(size)})
		admin.MakeRequest(t, req, http.StatusOK)
		require.Equal(t, int64(size), setting.Config().Actions.ArtifactStorageCompressionMinSize.Value(t.Context()))
	}
	setThreshold(len(stored) + 1)
	belowThreshold := finalize("compression-below-threshold", stored)
	require.NoError(t, queue.GetManager().FlushAll(t.Context(), 15*time.Second))
	belowThresholdArt := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: belowThreshold})
	assert.False(t, belowThresholdArt.IsZstdSeekable())
	assert.Equal(t, stored, MakeRequest(t, NewRequest(t, "GET", getURL("compression-below-threshold")), http.StatusOK).Body.Bytes())
	setThreshold(len(stored))
	defer setThreshold(int(setting.Actions.ArtifactStorageCompressionMinSize))
	id1 := finalize("compression-first", stored)
	id2 := finalize("compression-second", stored)
	require.NoError(t, queue.GetManager().FlushAll(t.Context(), 15*time.Second))
	for _, id := range []int64{id1, id2} {
		art := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: id})
		require.True(t, art.IsZstdSeekable())
		assert.Less(t, art.FileCompressedSize, art.FileSize)
	}
	setThreshold(512)
	id3 := finalize("compression-deflated", deflated)
	require.NoError(t, queue.GetManager().FlushAll(t.Context(), 15*time.Second))
	art := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: id3})
	require.False(t, art.IsZstdSeekable())
	assert.Equal(t, art.FileSize, art.FileCompressedSize)

	url := getURL("compression-first")
	assert.Contains(t, url, "DownloadArtifact")
	assert.Equal(t, stored, MakeRequest(t, NewRequest(t, "GET", url), http.StatusOK).Body.Bytes())
	rangeResp := MakeRequest(t, NewRequest(t, "GET", url).SetHeader("Range", "bytes=524200-524400"), http.StatusPartialContent)
	assert.Equal(t, stored[524200:524401], rangeResp.Body.Bytes())

	// Disabling new compression must not change how already encoded objects are downloaded.
	setting.Actions.ArtifactStorageCompression = setting.ArtifactCompressionNone
	assert.Equal(t, stored, MakeRequest(t, NewRequest(t, "GET", url), http.StatusOK).Body.Bytes())
	// Creating a second upload must not delete the currently finalized local/non-direct object.
	create("compression-first")
	assert.Equal(t, stored, MakeRequest(t, NewRequest(t, "GET", url), http.StatusOK).Body.Bytes())
	// A subsequent successful replacement must clear the old at-rest encoding.
	replacement := []byte(strings.Repeat("replacement", 1000))
	id := finalize("compression-first", replacement)
	require.NoError(t, queue.GetManager().FlushAll(t.Context(), 15*time.Second))
	current := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: id})
	assert.False(t, current.IsZstdSeekable())
	assert.Equal(t, replacement, MakeRequest(t, NewRequest(t, "GET", getURL("compression-first")), http.StatusOK).Body.Bytes())
}

type azureArtifactCompressionStorage struct {
	storage.ObjectStorage
	opens, saves, stats int
}

func (s *azureArtifactCompressionStorage) Open(p string) (storage.Object, error) {
	s.opens++
	return s.ObjectStorage.Open(p)
}

func (s *azureArtifactCompressionStorage) Save(p string, r io.Reader, size int64) (int64, error) {
	s.saves++
	return s.ObjectStorage.Save(p, r, size)
}

func (s *azureArtifactCompressionStorage) Stat(p string) (os.FileInfo, error) {
	s.stats++
	return s.ObjectStorage.Stat(p)
}

func TestActionsArtifactV4AzureCompression(t *testing.T) {
	endpoint := test.ExternalServiceHTTP(t, "TEST_AZURESTORAGE_ENDPOINT", "http://devstoreaccount1.azurite.local:10000")
	defer prepareTestEnvActionsArtifacts(t)()
	defer setArtifactCompressionMinimumForTest(t, 512)()
	cfg := &setting.Storage{Type: setting.AzureBlobStorageType, AzureBlobConfig: setting.AzureBlobStorageConfig{Endpoint: endpoint, AccountName: "devstoreaccount1", AccountKey: "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==", Container: "artifact-test-" + uuid.New().String(), ServeDirect: true}}
	st, err := storage.NewStorage(setting.AzureBlobStorageType, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, storage.Clean(st)) }()
	counted := &azureArtifactCompressionStorage{ObjectStorage: st}
	defer test.MockVariableValue(&storage.ActionsArtifacts, storage.ObjectStorage(counted))()
	defer test.MockVariableValue(&setting.Actions.ArtifactStorage, cfg)()
	token, err := actions_service.CreateAuthorizationToken(48, 792, 193)
	require.NoError(t, err)
	const prefix = "/twirp/github.actions.results.api.v1.ArtifactService/"
	data := testArtifactCompressionZIP(t, zip.Store)
	for _, tc := range []struct {
		name     string
		policy   setting.ArtifactCompressionPolicy
		checksum bool
	}{{"disabled-with-hash", setting.ArtifactCompressionNone, true}, {"disabled-no-hash", setting.ArtifactCompressionNone, false}, {"enabled", setting.ArtifactCompressionBalanced, true}} {
		t.Run(tc.name, func(t *testing.T) {
			defer test.MockVariableValue(&setting.Actions.ArtifactStorageCompression, tc.policy)()
			req := NewRequestWithBody(t, "POST", prefix+"CreateArtifact", toProtoJSON(&actions.CreateArtifactRequest{Version: 4, Name: tc.name, WorkflowRunBackendId: "792", WorkflowJobRunBackendId: "193"})).AddTokenAuth(token)
			var createResp actions.CreateArtifactResponse
			require.NoError(t, protojson.Unmarshal(MakeRequest(t, req, http.StatusOK).Body.Bytes(), &createResp))
			put, err := http.NewRequestWithContext(t.Context(), http.MethodPut, createResp.SignedUploadUrl, bytes.NewReader(data))
			require.NoError(t, err)
			put.Header.Set("x-ms-blob-type", "BlockBlob")
			resp, err := http.DefaultClient.Do(put)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusCreated, resp.StatusCode)
			counted.opens, counted.saves, counted.stats = 0, 0, 0
			var hash *wrapperspb.StringValue
			if tc.checksum {
				hash = wrapperspb.String(fmt.Sprintf("sha256:%x", sha256.Sum256(data)))
			}
			finalize := func() int64 {
				req := NewRequestWithBody(t, "POST", prefix+"FinalizeArtifact", toProtoJSON(&actions.FinalizeArtifactRequest{Name: tc.name, Size: int64(len(data)), Hash: hash, WorkflowRunBackendId: "792", WorkflowJobRunBackendId: "193"})).AddTokenAuth(token)
				var final actions.FinalizeArtifactResponse
				require.NoError(t, protojson.Unmarshal(MakeRequest(t, req, http.StatusOK).Body.Bytes(), &final))
				require.True(t, final.Ok)
				return final.ArtifactId
			}
			id := finalize()
			require.NoError(t, queue.GetManager().FlushAll(t.Context(), 15*time.Second))
			art := unittest.AssertExistsAndLoadBean(t, &actions_model.ActionArtifact{ID: id})
			if tc.policy.IsEnabled() {
				require.True(t, art.IsZstdSeekable())
				assert.Equal(t, 1, counted.saves)
				// A repeated Azure finalize must still validate the uploaded bytes.
				assert.Equal(t, id, finalize())
				r, err := actions_service.OpenArtifactStream(st, art)
				require.NoError(t, err)
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				assert.Equal(t, data, got)
			} else {
				assert.False(t, art.IsZstdSeekable())
				assert.Zero(t, counted.saves)
				if tc.checksum {
					assert.Equal(t, 1, counted.opens)
					assert.Zero(t, counted.stats)
				} else {
					assert.Zero(t, counted.opens)
					assert.Equal(t, 1, counted.stats)
				}
			}
		})
	}
}
