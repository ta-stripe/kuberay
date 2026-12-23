package s3

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionFingerprintVersionsAndListingOrder(t *testing.T) {
	var mu sync.Mutex
	objects := []sourceObject{{Key: "root/prefix/session/a.jsonl", Size: 10, ETag: "first", Modified: time.Unix(1, 0).UTC()}, {Key: "root/prefix/session/b.jsonl", Size: 20, ETag: "second", Modified: time.Unix(2, 0).UTC()}}
	fail := false
	r := testS3(t, func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, err := fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`)
		assert.NoError(t, err)
		for _, object := range objects {
			_, err := fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag><LastModified>%s</LastModified></Contents>`, object.Key, object.Size, object.ETag, object.Modified.Format(time.RFC3339))
			assert.NoError(t, err)
		}
		_, err = fmt.Fprint(w, `</ListBucketResult>`)
		assert.NoError(t, err)
	})
	baseline, err := r.SessionFingerprint(t.Context(), "prefix", "session")
	require.NoError(t, err)
	mu.Lock()
	objects[0], objects[1] = objects[1], objects[0]
	mu.Unlock()
	reordered, err := r.SessionFingerprint(t.Context(), "prefix", "session")
	require.NoError(t, err)
	assert.Equal(t, baseline, reordered)
	tests := []struct {
		name   string
		change func(*sourceObject)
	}{
		{name: "key", change: func(o *sourceObject) { o.Key += ".new" }},
		{name: "size", change: func(o *sourceObject) { o.Size++ }},
		{name: "etag", change: func(o *sourceObject) { o.ETag += "changed" }},
		{name: "modified", change: func(o *sourceObject) { o.Modified = o.Modified.Add(time.Second) }},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			mu.Lock()
			saved := objects[0]
			testCase.change(&objects[0])
			mu.Unlock()
			changed, err := r.SessionFingerprint(t.Context(), "prefix", "session")
			require.NoError(t, err)
			assert.NotEqual(t, baseline, changed)
			mu.Lock()
			objects[0] = saved
			mu.Unlock()
		})
	}
	mu.Lock()
	fail = true
	mu.Unlock()
	fingerprint, err := r.SessionFingerprint(t.Context(), "prefix", "session")
	require.Error(t, err)
	assert.Empty(t, fingerprint)
}
