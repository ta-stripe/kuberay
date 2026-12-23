package s3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
)

type sourceObject struct {
	Key      string
	ETag     string
	Size     int64
	Modified time.Time
}

// SessionFingerprint includes every object under the session, so changes to
// task events, node events, or dashboard log events invalidate a saved snapshot.
func (r *RayLogsHandler) SessionFingerprint(ctx context.Context, prefix, session string) (string, error) {
	var objects []sourceObject
	sourcePrefix := path.Join(r.S3RootDir, prefix, session) + "/"
	err := r.S3Client.ListObjectsV2PagesWithContext(ctx, &awss3.ListObjectsV2Input{Bucket: new(r.S3Bucket), Prefix: new(sourcePrefix), MaxKeys: aws.Int64(1000)}, func(page *awss3.ListObjectsV2Output, _ bool) bool {
		for _, object := range page.Contents {
			objects = append(objects, sourceObject{Key: aws.StringValue(object.Key), ETag: aws.StringValue(object.ETag), Size: aws.Int64Value(object.Size), Modified: aws.TimeValue(object.LastModified)})
		}
		return true
	})
	if err != nil {
		return "", err
	}
	slices.SortFunc(objects, func(a, b sourceObject) int { return strings.Compare(a.Key, b.Key) })
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	// Include backend identity to separate identical session names in different stores.
	if err := encoder.Encode([]string{"s3", r.S3Bucket, sourcePrefix}); err != nil {
		return "", err
	}
	for _, object := range objects {
		if err := encoder.Encode(object); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
