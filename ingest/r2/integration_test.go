//go:build integration

// This file is compiled ONLY under `-tags integration`, so the default
// `go test ./...` run stays fully hermetic (zero skips, no Docker, no network).
// When opted in, it runs the SAME conformance suite the fake-backed tests run, but
// against a real S3-compatible store, plus a real on-store corruption check.
//
// Run against a local MinIO (start it once with Docker):
//
//	docker run -d --name provenir-minio -p 9000:9000 \
//	  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
//	  minio/minio server /data
//	PROVENIR_S3_ENDPOINT=http://localhost:9000 \
//	PROVENIR_S3_REGION=us-east-1 \
//	PROVENIR_S3_BUCKET=provenir-itest \
//	PROVENIR_S3_ACCESS_KEY=minioadmin \
//	PROVENIR_S3_SECRET_KEY=minioadmin \
//	PROVENIR_S3_PATH_STYLE=1 \
//	  go test -tags integration -race -count=1 -timeout 120s ./ingest/r2/...
//
// Run against real Cloudflare R2: set PROVENIR_S3_ENDPOINT to the account endpoint
// (https://<accountid>.r2.cloudflarestorage.com), REGION=auto, and R2 API-token
// credentials; the bucket must already exist (or the token must allow create).
package r2

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithy "github.com/aws/smithy-go"

	"github.com/pinakes/pinakes/engine/snapshot"
)

func TestIntegration_RealStore(t *testing.T) {
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Skipf("integration store not configured (set PROVENIR_S3_*): %v", err)
	}
	ctx := context.Background()
	client := rawClient(ctx, t, cfg)
	ensureBucket(ctx, t, client, cfg.Bucket)

	// Every backend instance gets a unique key prefix within the shared bucket, so
	// the conformance subtests are isolated from each other and from prior runs.
	runRoot := fmt.Sprintf("itest/%d/", time.Now().UnixNano())
	t.Cleanup(func() { sweep(context.Background(), client, cfg.Bucket, runRoot) })

	var counter int64
	newBackend := func(t *testing.T) snapshot.Backend {
		n := atomic.AddInt64(&counter, 1)
		c := cfg
		c.KeyPrefix = fmt.Sprintf("%ssub-%d/", runRoot, n)
		be, err := New(ctx, c)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return be
	}

	// The full behavioral + accounting contract, now against a real store.
	runBackendConformance(t, newBackend)

	// Real on-store corruption: write bytes that do NOT match the key directly via
	// the raw client (bypassing the backend's hash check), then prove the backend's
	// Get rejects them with ErrCorrupt rather than returning wrong data.
	t.Run("RealCorruptionDetected", func(t *testing.T) {
		prefix := runRoot + "corrupt/"
		c := cfg
		c.KeyPrefix = prefix
		be, err := New(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		good := []byte("authentic content")
		key := hashKey(good)
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(cfg.Bucket),
			Key:    aws.String(prefix + key),
			Body:   strings.NewReader("CORRUPTED PAYLOAD"),
		}); err != nil {
			t.Fatalf("seed corrupt object: %v", err)
		}
		if _, err := be.Get(key, nil); !errors.Is(err, snapshot.ErrCorrupt) {
			t.Fatalf("Get of on-store-corrupted object must return ErrCorrupt, got %v", err)
		}
	})
}

func rawClient(ctx context.Context, t *testing.T, cfg Config) *s3.Client {
	t.Helper()
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.region()),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		),
	)
	if err != nil {
		t.Fatalf("load aws config: %v", err)
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.UsePathStyle
	})
}

func ensureBucket(ctx context.Context, t *testing.T, client *s3.Client, bucket string) {
	t.Helper()
	_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	if err != nil {
		// Tolerate "already exists / already owned by you"; fail on anything else
		// only if the bucket then proves unreachable below.
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.ErrorCode() {
			case "BucketAlreadyOwnedByYou", "BucketAlreadyExists":
				// fine
			default:
				t.Logf("CreateBucket(%s): %v (continuing to reachability check)", bucket, err)
			}
		}
	}
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("bucket %q is not reachable: %v", bucket, err)
	}
}

// sweep best-effort deletes every object under prefix, so an integration run does
// not leave debris in the bucket.
func sweep(ctx context.Context, client *s3.Client, bucket, prefix string) {
	var token *string
	for {
		out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return
		}
		for i := range out.Contents {
			if out.Contents[i].Key == nil {
				continue
			}
			_, _ = client.DeleteObject(ctx, &s3.DeleteObjectInput{
				Bucket: aws.String(bucket),
				Key:    out.Contents[i].Key,
			})
		}
		if out.IsTruncated != nil && *out.IsTruncated && out.NextContinuationToken != nil {
			token = out.NextContinuationToken
			continue
		}
		return
	}
}
