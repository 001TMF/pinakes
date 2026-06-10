package r2

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Config describes how to reach one S3-compatible bucket. The same struct serves
// Cloudflare R2 (Endpoint = https://<accountid>.r2.cloudflarestorage.com, Region
// "auto") and any other S3 store such as MinIO (Endpoint = http://host:9000,
// Region "us-east-1", UsePathStyle = true) — the backend code does not care which.
type Config struct {
	// Endpoint is the S3 service endpoint URL. REQUIRED. For R2 this is the
	// account endpoint (no bucket in the host). For MinIO it is the server URL.
	Endpoint string

	// Region is the S3 region. R2 ignores it but the SigV4 signer requires a
	// value; "auto" is R2's convention. Defaults to "auto" when empty.
	Region string

	// Bucket is the target bucket name. REQUIRED. The bucket must already exist;
	// this backend never creates buckets (that is a provisioning concern).
	Bucket string

	// AccessKeyID / SecretAccessKey are the S3 credentials. REQUIRED. They are
	// passed as static credentials; this backend never reads the ambient AWS
	// credential chain, so it cannot accidentally pick up unrelated credentials.
	AccessKeyID     string
	SecretAccessKey string

	// KeyPrefix is an optional namespace prepended to every object key, e.g.
	// "lit/" to keep the literature domain's objects in their own namespace within
	// a shared bucket (ARXIV.md: "its own storage namespace"). It is transparent:
	// callers always use bare 64-hex content keys, and List strips the prefix back
	// off. Empty (the default) means objects sit at the bucket root.
	KeyPrefix string

	// UsePathStyle selects path-style addressing (bucket in the path) over
	// virtual-hosted addressing (bucket in the host). MinIO and many S3-compatible
	// stores require path-style; R2 accepts it too, so it is a safe default to set
	// true for non-AWS endpoints.
	UsePathStyle bool
}

// region returns the configured region or the R2 default.
func (c Config) region() string {
	if c.Region == "" {
		return "auto"
	}
	return c.Region
}

// validate reports a single, complete error naming every missing required field,
// so a misconfiguration is one loud failure rather than a sequence of them.
func (c Config) validate() error {
	var missing []string
	if c.Endpoint == "" {
		missing = append(missing, "Endpoint")
	}
	if c.Bucket == "" {
		missing = append(missing, "Bucket")
	}
	if c.AccessKeyID == "" {
		missing = append(missing, "AccessKeyID")
	}
	if c.SecretAccessKey == "" {
		missing = append(missing, "SecretAccessKey")
	}
	if len(missing) > 0 {
		return fmt.Errorf("r2: incomplete Config, missing required field(s): %s", strings.Join(missing, ", "))
	}
	return nil
}

// ConfigFromEnv builds a Config from PROVENIR_S3_* environment variables. It is
// the construction path used by the integration test and by a deployed binary
// that takes its object-store credentials from the environment:
//
//	PROVENIR_S3_ENDPOINT      service endpoint URL            (required)
//	PROVENIR_S3_BUCKET        bucket name                     (required)
//	PROVENIR_S3_ACCESS_KEY    access key id                   (required)
//	PROVENIR_S3_SECRET_KEY    secret access key               (required)
//	PROVENIR_S3_REGION        region                          (optional, default "auto")
//	PROVENIR_S3_KEY_PREFIX    object key namespace prefix     (optional)
//	PROVENIR_S3_PATH_STYLE    "1"/"true" => path-style        (optional, default false)
//
// The returned Config is validated; an incomplete environment is a loud error.
func ConfigFromEnv() (Config, error) {
	pathStyle := false
	if v := os.Getenv("PROVENIR_S3_PATH_STYLE"); v != "" {
		// Parse loosely: anything strconv reads as true, plus the bare "1".
		if b, err := strconv.ParseBool(v); err == nil {
			pathStyle = b
		}
	}
	c := Config{
		Endpoint:        os.Getenv("PROVENIR_S3_ENDPOINT"),
		Region:          os.Getenv("PROVENIR_S3_REGION"),
		Bucket:          os.Getenv("PROVENIR_S3_BUCKET"),
		AccessKeyID:     os.Getenv("PROVENIR_S3_ACCESS_KEY"),
		SecretAccessKey: os.Getenv("PROVENIR_S3_SECRET_KEY"),
		KeyPrefix:       os.Getenv("PROVENIR_S3_KEY_PREFIX"),
		UsePathStyle:    pathStyle,
	}
	if err := c.validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}
