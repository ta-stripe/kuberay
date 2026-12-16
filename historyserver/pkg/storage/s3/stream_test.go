package s3

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testS3(t *testing.T, handler http.HandlerFunc) *RayLogsHandler {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	sess, err := session.NewSession(&aws.Config{Endpoint: new(server.URL), Region: new("us-east-1"), S3ForcePathStyle: new(true), Credentials: credentials.AnonymousCredentials, MaxRetries: new(0)})
	require.NoError(t, err)
	return &RayLogsHandler{S3Client: awss3.New(sess), S3Bucket: "example", S3RootDir: "root"}
}

func TestOpenContentStreamsAndCancels(t *testing.T) {
	r := testS3(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Length", "6")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-req.Context().Done()
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	start := time.Now()
	body, err := r.OpenContent(ctx, "prefix", "events.jsonl")
	require.NoError(t, err)
	defer func() { require.NoError(t, body.Close()) }()
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	cancel()
	_, err = io.ReadAll(body)
	require.Error(t, err)
}

func TestListFilesContextPagination(t *testing.T) {
	calls := 0
	r := testS3(t, func(w http.ResponseWriter, req *http.Request) {
		calls++
		assert.Equal(t, "1000", req.URL.Query().Get("max-keys"))
		assert.Equal(t, "root/prefix/session/", req.URL.Query().Get("prefix"))
		if req.URL.Query().Get("continuation-token") == "next" {
			_, err := fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>root/prefix/session/events.jsonl</Key></Contents></ListBucketResult>`)
			assert.NoError(t, err)
		} else {
			_, err := fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken><CommonPrefixes><Prefix>root/prefix/session/node/</Prefix></CommonPrefixes></ListBucketResult>`)
			assert.NoError(t, err)
		}
	})
	files, err := r.ListFilesContext(t.Context(), "prefix", "session")
	require.NoError(t, err)
	assert.Equal(t, []string{"node/", "events.jsonl"}, files)
	assert.Equal(t, 2, calls)
}
