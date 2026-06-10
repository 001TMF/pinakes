package r2

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/pinakes/pinakes/engine/snapshot"
)

// lockShards is the number of per-key write-serialization shards. A key (a 64-hex
// SHA-256) maps to a shard by its first byte, which is uniformly distributed, so
// concurrent writes of the SAME key always take the same shard (serialized, like
// FSBackend's per-key lock) while different keys almost never contend. Bounded
// memory, unlike a grow-forever per-key map.
const lockShards = 256

// objectAPI is the narrow slice of the S3 API this backend needs — exactly five
// operations, with signatures that match *s3.Client method-for-method so the real
// client satisfies it directly (see the compile-time assertion below) and an
// in-memory fake can satisfy it in tests. This is the seam that keeps the AWS SDK
// out of the backend's logic: every method below is expressed in these five calls,
// so the content-addressing and op-accounting are testable with no network.
type objectAPI interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

// The production client satisfies the seam.
var _ objectAPI = (*s3.Client)(nil)

// Backend is a content-addressed object store backed by an S3-compatible service
// (Cloudflare R2 by default). It implements snapshot.Backend.
type Backend struct {
	api    objectAPI
	bucket string
	prefix string
	ctx    context.Context

	// locks serializes concurrent writes of the same key within this process so
	// the OpStats accounting matches FSBackend (exactly one billed Put + one
	// BytesWritten per new object) and redundant uploads are avoided. It is a
	// fixed shard array (bounded memory). Cross-process concurrency is not
	// serialized here — there, correctness still rests on content-addressing: a
	// double-write of identical bytes is harmless.
	locks []sync.Mutex
}

// Backend implements the snapshot seam.
var _ snapshot.Backend = (*Backend)(nil)

// New constructs a Backend talking to a real S3-compatible store described by cfg.
// It builds an *s3.Client with static credentials and a custom base endpoint, and
// never consults the ambient AWS credential chain. The bucket is NOT created — it
// must already exist.
func New(ctx context.Context, cfg Config) (*Backend, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.region()),
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("r2: load aws config: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.UsePathStyle
	})
	return &Backend{
		api:    client,
		bucket: cfg.Bucket,
		prefix: cfg.KeyPrefix,
		ctx:    ctx,
		locks:  make([]sync.Mutex, lockShards),
	}, nil
}

// newWithAPI wraps a caller-supplied objectAPI (used by tests to inject an
// in-memory fake, and by the integration test to share one configured client).
func newWithAPI(ctx context.Context, api objectAPI, bucket, prefix string) *Backend {
	if ctx == nil {
		ctx = context.Background()
	}
	return &Backend{api: api, bucket: bucket, prefix: prefix, ctx: ctx, locks: make([]sync.Mutex, lockShards)}
}

// objKey maps a bare content key to its physical object name (prefix + key).
func (b *Backend) objKey(key string) string { return b.prefix + key }

// keyLock returns the write-serialization shard for key. key is a validated
// 64-hex string, so key[:2] is its uniformly-distributed first byte.
func (b *Backend) keyLock(key string) *sync.Mutex {
	shard, _ := strconv.ParseUint(key[:2], 16, 16)
	return &b.locks[shard%uint64(len(b.locks))]
}

// Put stores content under key, which MUST be the lowercase-hex SHA-256 of
// content. It verifies that invariant before any network call (mismatch =>
// snapshot.ErrCorrupt), then HEADs the object (one Exists op) and uploads only if
// absent (one Put op + BytesWritten). Idempotent: a re-Put of present bytes writes
// nothing and reports alreadyExisted=true.
func (b *Backend) Put(key string, content []byte, st *snapshot.OpStats) (bool, error) {
	if !validKey(key) {
		return false, fmt.Errorf("r2: invalid object key %q", key)
	}
	if got := hashKey(content); got != key {
		return false, fmt.Errorf("%w: key=%s computed=%s", snapshot.ErrCorrupt, key, got)
	}

	// Serialize same-key writes in-process so the HEAD+PUT window is atomic per
	// key: exactly one racing writer of a new key sees the miss and bills the Put,
	// the rest observe the now-present object and dedup. This is what keeps the
	// OpStats accounting identical to FSBackend under concurrency.
	lk := b.keyLock(key)
	lk.Lock()
	defer lk.Unlock()

	addExists(st)
	exists, err := b.head(key)
	if err != nil {
		return false, err
	}
	if exists {
		return true, nil // content-addressed dedup no-op.
	}

	_, err = b.api.PutObject(b.ctx, &s3.PutObjectInput{
		Bucket:        aws.String(b.bucket),
		Key:           aws.String(b.objKey(key)),
		Body:          bytes.NewReader(content),
		ContentLength: aws.Int64(int64(len(content))),
	})
	if err != nil {
		return false, fmt.Errorf("r2: put %s: %w", key, err)
	}
	addPut(st, int64(len(content)))
	return false, nil
}

// Get returns the bytes stored under key, re-verifying they hash to key
// (snapshot.ErrCorrupt on mismatch) so a Get is self-checking even if the store
// returns wrong bytes. A missing object is snapshot.ErrNotFound. Counts one Get
// only on a successful, verified read — matching FSBackend, a not-found or corrupt
// Get bills no op.
func (b *Backend) Get(key string, st *snapshot.OpStats) ([]byte, error) {
	if !validKey(key) {
		return nil, fmt.Errorf("r2: invalid object key %q", key)
	}
	out, err := b.api.GetObject(b.ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(b.objKey(key)),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("%w: %s", snapshot.ErrNotFound, key)
		}
		return nil, fmt.Errorf("r2: get %s: %w", key, err)
	}
	if out.Body == nil {
		// A conformant store always returns a body on a 200; a nil body is a
		// degenerate response. Surface it as an error, never a panic — FSBackend's
		// Get has no crash path and neither may this.
		return nil, fmt.Errorf("r2: get %s: store returned a nil response body", key)
	}
	defer out.Body.Close()
	content, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("r2: read object body %s: %w", key, err)
	}
	if got := hashKey(content); got != key {
		return nil, fmt.Errorf("%w: key=%s computed=%s", snapshot.ErrCorrupt, key, got)
	}
	addGet(st, int64(len(content)))
	return content, nil
}

// Has reports existence via a HEAD (one Exists op) without transferring bytes.
func (b *Backend) Has(key string, st *snapshot.OpStats) (bool, error) {
	if !validKey(key) {
		return false, fmt.Errorf("r2: invalid object key %q", key)
	}
	addExists(st)
	return b.head(key)
}

// List returns every content key in the bucket (within the configured prefix), in
// ascending order, filtered to well-formed 64-hex keys so stray objects never
// surface. It follows ListObjectsV2 continuation tokens to enumerate buckets of
// any size, but bills exactly one List op regardless of how many pages it fetched
// — the accounting model treats a full listing as one operation, matching
// FSBackend and snapshot.Backend's documented contract.
func (b *Backend) List(st *snapshot.OpStats) ([]string, error) {
	addList(st)
	var keys []string
	var token *string // the continuation token sent on the NEXT request
	for {
		if err := b.ctx.Err(); err != nil {
			return nil, fmt.Errorf("r2: list: %w", err)
		}
		in := &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket)}
		if b.prefix != "" {
			in.Prefix = aws.String(b.prefix)
		}
		if token != nil {
			in.ContinuationToken = token
		}
		out, err := b.api.ListObjectsV2(b.ctx, in)
		if err != nil {
			return nil, fmt.Errorf("r2: list: %w", err)
		}
		for i := range out.Contents {
			if out.Contents[i].Key == nil {
				continue
			}
			k := strings.TrimPrefix(*out.Contents[i].Key, b.prefix)
			if validKey(k) {
				keys = append(keys, k)
			}
		}

		// Done when the page is not truncated.
		if out.IsTruncated == nil || !*out.IsTruncated {
			break
		}
		// Truncated: the store MUST hand us a usable, advancing continuation token.
		// A missing/empty token would silently truncate the listing; a repeated
		// token would loop forever. Both are non-conforming behaviors (R2 and other
		// S3-compatible gateways are not guaranteed to obey S3 exactly) — fail
		// loudly rather than return a partial set or hang. This mirrors the AWS SDK
		// paginator's own termination guards, but turns the ambiguous case into an
		// error instead of a silent stop, per the no-silent-failure rule.
		next := out.NextContinuationToken
		if next == nil || *next == "" {
			return nil, fmt.Errorf("r2: list: store reported truncation but returned no continuation token (listing would be incomplete)")
		}
		if token != nil && *token == *next {
			return nil, fmt.Errorf("r2: list: store returned a non-advancing continuation token %q (listing would not terminate)", *next)
		}
		token = next
	}
	sort.Strings(keys)
	return keys, nil
}

// Delete removes key (one Delete op). Deleting an absent key is not an error —
// S3 DeleteObject is idempotent — so GC can be re-run safely.
func (b *Backend) Delete(key string, st *snapshot.OpStats) error {
	if !validKey(key) {
		return fmt.Errorf("r2: invalid object key %q", key)
	}
	addDelete(st)
	_, err := b.api.DeleteObject(b.ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(b.objKey(key)),
	})
	if err != nil {
		return fmt.Errorf("r2: delete %s: %w", key, err)
	}
	return nil
}

// head reports object existence, translating a not-found error into (false, nil)
// and any other error into a wrapped failure. It is the shared helper behind Has
// and Put's dedup check.
func (b *Backend) head(key string) (bool, error) {
	_, err := b.api.HeadObject(b.ctx, &s3.HeadObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(b.objKey(key)),
	})
	if err == nil {
		return true, nil
	}
	if isNotFound(err) {
		return false, nil
	}
	return false, fmt.Errorf("r2: head %s: %w", key, err)
}

// isNotFound reports whether err is S3's "object does not exist" across the shapes
// the SDK can surface it in: the modeled NoSuchKey (GetObject), the modeled
// NotFound (HeadObject), any smithy APIError whose code says so, or a transport
// ResponseError carrying HTTP 404. Being liberal here is correct — every one of
// these means "absent", and conflating them with a real error would turn a normal
// miss into a loud failure.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return true
	}
	var nf *types.NotFound
	if errors.As(err, &nf) {
		return true
	}
	// A structured API error code is authoritative. Object-absence codes are
	// not-found; a code that names a DIFFERENT condition — notably NoSuchBucket,
	// which is ALSO served as HTTP 404 — must NOT be swallowed as a missing object,
	// or a misconfigured/missing bucket would read as an empty store (a silent
	// failure). Decide on the code and do not fall through to the status check.
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return true
		case "NoSuchBucket":
			return false
		}
		// Unknown code: fall through to the status-based check below.
	}
	// Bodyless responses (e.g. a HEAD 404 with no parseable error code) carry only
	// an HTTP status. Accept a 404 regardless of which transport wrapper carries it
	// — the aws wrapper the middleware emits today, or the bare smithy one.
	var awsResp *awshttp.ResponseError
	if errors.As(err, &awsResp) && awsResp.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	var smithyResp *smithyhttp.ResponseError
	if errors.As(err, &smithyResp) && smithyResp.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

// keyRe validates a content key as a bare lowercase hex SHA-256 (64 hex chars, no
// "sha256:" prefix, no slashes). It is the SAME shape the snapshot package's
// validKey enforces; that helper is unexported, so this package owns an identical
// copy to keep the content-addressing invariant local and dependency-free. The
// conformance suite proves the two agree by running against both backends.
var keyRe = regexp.MustCompile(`^[0-9a-f]{64}$`)

func validKey(k string) bool { return keyRe.MatchString(k) }

// hashKey returns the bare lowercase-hex SHA-256 of content — the content key it
// is stored under. Identical to snapshot.hashKey (unexported there).
func hashKey(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// addPut/addGet/addExists/addList/addDelete are nil-tolerant OpStats mutators.
// snapshot.OpStats exports its counter fields but not its add* methods, so this
// package re-implements them with the same nil-receiver tolerance the engine uses.
func addPut(st *snapshot.OpStats, n int64) {
	if st != nil {
		st.Puts++
		st.BytesWritten += n
	}
}

func addGet(st *snapshot.OpStats, n int64) {
	if st != nil {
		st.Gets++
		st.BytesRead += n
	}
}

func addExists(st *snapshot.OpStats) {
	if st != nil {
		st.Exists++
	}
}

func addList(st *snapshot.OpStats) {
	if st != nil {
		st.Lists++
	}
}

func addDelete(st *snapshot.OpStats) {
	if st != nil {
		st.Deletes++
	}
}
