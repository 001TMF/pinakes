package r2

import (
	"bytes"
	"context"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// fakeS3 is an in-memory objectAPI used to prove the backend's content-addressing
// and op-accounting logic hermetically — no network, no Docker, race-safe. It
// reproduces the S3 semantics the backend actually depends on:
//
//   - GetObject of an absent key returns *types.NoSuchKey (what S3 returns).
//   - HeadObject of an absent key returns *types.NotFound (what S3 returns).
//   - DeleteObject of an absent key succeeds (S3 delete is idempotent).
//   - ListObjectsV2 sorts keys, honors a Prefix, and paginates via a
//     ContinuationToken when pageSize > 0 — so the backend's pagination loop is
//     exercised for real.
//
// It deliberately does NOT verify content hashes: that is the backend's job, and
// poison() lets a test store mismatched bytes under a key to prove the backend
// catches it on Get. The injectable *Err fields let adversarial tests force a
// transport failure on any one operation.
type fakeS3 struct {
	mu       sync.Mutex
	objects  map[string][]byte
	pageSize int // 0 => single page; >0 forces pagination at this many keys/page

	putErr, getErr, headErr, listErr, delErr error

	// Full per-op overrides for pathological-response tests (nil body, stuck/empty
	// continuation tokens, truncated-without-token). When set, they replace the
	// default behavior entirely.
	getFn  func(*s3.GetObjectInput) (*s3.GetObjectOutput, error)
	listFn func(*s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)
}

func newFakeS3() *fakeS3 { return &fakeS3{objects: map[string][]byte{}} }

func (f *fakeS3) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if f.putErr != nil {
		return nil, f.putErr
	}
	body, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[aws.ToString(in.Key)] = body
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if f.getFn != nil {
		return f.getFn(in)
	}
	if f.getErr != nil {
		return nil, f.getErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[aws.ToString(in.Key)]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	cp := append([]byte(nil), b...)
	return &s3.GetObjectOutput{
		Body:          io.NopCloser(bytes.NewReader(cp)),
		ContentLength: aws.Int64(int64(len(cp))),
	}, nil
}

func (f *fakeS3) HeadObject(_ context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	if f.headErr != nil {
		return nil, f.headErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.objects[aws.ToString(in.Key)]; !ok {
		return nil, &types.NotFound{}
	}
	return &s3.HeadObjectOutput{}, nil
}

func (f *fakeS3) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if f.listFn != nil {
		return f.listFn(in)
	}
	if f.listErr != nil {
		return nil, f.listErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix := aws.ToString(in.Prefix)
	all := make([]string, 0, len(f.objects))
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			all = append(all, k)
		}
	}
	sort.Strings(all) // S3 returns keys in ascending UTF-8 order.

	start := 0
	if in.ContinuationToken != nil {
		// Tokens are opaque to the backend; the fake encodes the next offset.
		if n, err := strconv.Atoi(*in.ContinuationToken); err == nil {
			start = n
		}
	}
	if start > len(all) {
		start = len(all)
	}
	end := len(all)
	truncated := false
	if f.pageSize > 0 && start+f.pageSize < end {
		end = start + f.pageSize
		truncated = true
	}

	out := &s3.ListObjectsV2Output{}
	for _, k := range all[start:end] {
		key := k
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key)})
	}
	if truncated {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (f *fakeS3) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	if f.delErr != nil {
		return nil, f.delErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, aws.ToString(in.Key)) // idempotent, like S3.
	return &s3.DeleteObjectOutput{}, nil
}

// poison writes raw bytes under a physical object name, bypassing the backend's
// hash check, so a test can prove Get detects on-store corruption.
func (f *fakeS3) poison(physicalKey string, bad []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[physicalKey] = bad
}

// store directly writes a raw object (physical name) without going through the
// backend — used to seed a stray, non-content-key object for List filtering.
func (f *fakeS3) store(physicalKey string, b []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[physicalKey] = append([]byte(nil), b...)
}

func (f *fakeS3) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

// the fake satisfies the seam.
var _ objectAPI = (*fakeS3)(nil)
