package r2

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/pinakes/pinakes/engine/snapshot"
)

// These tests lock in the fixes for the adversarial-verification findings, so a
// regression is caught immediately. Each maps to a specific finding.

// Finding (integrity/errors HIGH): List must not loop forever on a store that
// re-emits the same continuation token while claiming truncation.
func TestList_NonAdvancingToken_IsLoudErrorNotInfiniteLoop(t *testing.T) {
	fake := newFakeS3()
	calls := 0
	fake.listFn = func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		calls++
		return &s3.ListObjectsV2Output{
			Contents:              []types.Object{{Key: aws.String(hashKey([]byte("a")))}},
			IsTruncated:           aws.Bool(true),
			NextContinuationToken: aws.String("STUCK"), // never advances
		}, nil
	}
	be := newWithAPI(context.Background(), fake, "b", "")
	_, err := be.List(nil)
	if err == nil {
		t.Fatal("List must return an error on a non-advancing continuation token, not loop or silently stop")
	}
	if calls > 3 {
		t.Fatalf("List should detect the repeated token within a couple of pages, made %d calls", calls)
	}
}

// Finding (integrity/errors MEDIUM): List must be loud, not silently partial, when
// a store claims truncation but hands back no continuation token.
func TestList_TruncatedWithoutToken_IsLoudError(t *testing.T) {
	fake := newFakeS3()
	fake.listFn = func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		return &s3.ListObjectsV2Output{
			Contents:              []types.Object{{Key: aws.String(hashKey([]byte("a")))}},
			IsTruncated:           aws.Bool(true),
			NextContinuationToken: nil, // truncated but untokened -> would silently drop keys
		}, nil
	}
	be := newWithAPI(context.Background(), fake, "b", "")
	if _, err := be.List(nil); err == nil {
		t.Fatal("List must error (never silently truncate) when truncation has no continuation token")
	}
}

// Same class: an empty-string token is as useless as a nil one.
func TestList_EmptyToken_IsLoudError(t *testing.T) {
	fake := newFakeS3()
	fake.listFn = func(in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		return &s3.ListObjectsV2Output{
			Contents:              []types.Object{{Key: aws.String(hashKey([]byte("a")))}},
			IsTruncated:           aws.Bool(true),
			NextContinuationToken: aws.String(""),
		}, nil
	}
	be := newWithAPI(context.Background(), fake, "b", "")
	if _, err := be.List(nil); err == nil {
		t.Fatal("List must error on an empty continuation token paired with truncation")
	}
}

// Finding (errors/adapter LOW): Get must surface a degenerate nil-Body response as
// an error, never panic — FSBackend.Get has no crash path.
func TestGet_NilBody_ReturnsErrorNotPanic(t *testing.T) {
	fake := newFakeS3()
	fake.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
		return &s3.GetObjectOutput{Body: nil}, nil // 200 with no body
	}
	be := newWithAPI(context.Background(), fake, "b", "")
	_, err := be.Get(hashKey([]byte("x")), nil) // must not panic
	if err == nil {
		t.Fatal("Get with a nil response body must return an error")
	}
	if errors.Is(err, snapshot.ErrNotFound) || errors.Is(err, snapshot.ErrCorrupt) {
		t.Fatalf("a nil-body response is a degenerate store error, not a miss/corruption: %v", err)
	}
}

// Finding (errors LOW + no-silent-failure): a 404 maps to not-found only when it
// means "object absent". NoSuchBucket is ALSO HTTP 404 but means the bucket is
// gone — it must surface loudly, not read as an empty store.
func TestIsNotFound_404Classification(t *testing.T) {
	// Build the realistic wrapped shape the SDK middleware produces: an
	// aws ResponseError around a smithy ResponseError (HTTP 404) optionally
	// carrying a modeled API error code.
	mk404 := func(code string) error {
		var inner error
		if code != "" {
			inner = &smithy.GenericAPIError{Code: code, Message: code}
		}
		re := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
			Err:      inner,
		}
		return &awshttp.ResponseError{ResponseError: re, RequestID: "req-id"}
	}

	if !isNotFound(mk404("")) {
		t.Fatal("a bodyless/code-less HTTP 404 (e.g. HEAD of a missing object) must be treated as not-found")
	}
	if !isNotFound(mk404("NoSuchKey")) {
		t.Fatal("NoSuchKey (404) must be treated as not-found")
	}
	if isNotFound(mk404("NoSuchBucket")) {
		t.Fatal("NoSuchBucket (404) must NOT be treated as not-found — a missing bucket is a loud failure, not an absent object")
	}
}

// And end-to-end: a NoSuchBucket on Get surfaces as a loud error, not ErrNotFound.
func TestGet_NoSuchBucket_IsLoudNotErrNotFound(t *testing.T) {
	noSuchBucket := &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
			Err:      &smithy.GenericAPIError{Code: "NoSuchBucket", Message: "no such bucket"},
		},
		RequestID: "req-id",
	}
	fake := newFakeS3()
	fake.getErr = noSuchBucket
	be := newWithAPI(context.Background(), fake, "missing-bucket", "")
	_, err := be.Get(hashKey([]byte("x")), nil)
	if err == nil {
		t.Fatal("Get against a missing bucket must return an error")
	}
	if errors.Is(err, snapshot.ErrNotFound) {
		t.Fatalf("Get against a MISSING BUCKET must not be ErrNotFound (would read as an empty store): %v", err)
	}
}

// Finding (errors LOW): a bare smithy-transport ResponseError carrying 404 (not
// wrapped in the aws variant) is still recognized as not-found.
func TestIsNotFound_BareSmithyResponseError404(t *testing.T) {
	bare := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
		Err:      nil,
	}
	if !isNotFound(bare) {
		t.Fatal("a bare *smithyhttp.ResponseError with HTTP 404 must be recognized as not-found")
	}
}
