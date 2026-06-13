package provider

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/pinakes/pinakes/connectors"
)

// errURLTransport is a base transport that fails with an error embedding the full
// request URL — exactly what a net/http transport error can do — so a test can
// prove the credential RoundTripper scrubs the key (which it put in the URL query)
// out of the propagated error.
type errURLTransport struct{}

func (errURLTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return nil, fmt.Errorf("Get %q: dial tcp: connection refused", req.URL.String())
}

// recordingTransport is a base http.RoundTripper that records the (possibly
// key-mutated) request it is handed and returns a fixed body. It is what the
// credential RoundTripper delegates to, so it sees exactly what would go on the
// wire — letting a test assert the key WAS attached to the outbound request while
// the response body (which becomes RawRecord.Raw) is independent of the key.
type recordingTransport struct {
	lastReq  *http.Request
	lastURL  string
	respBody []byte
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.lastReq = req
	rt.lastURL = req.URL.String()
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader(rt.respBody)),
		Request:    req,
	}, nil
}

// testSpecs returns the two keyed NCBI specs plus a non-keyed (auth:none) spec, so
// a test can prove the key is attached for the keyed hosts and NOT for the
// auth:none host.
func testSpecs() []connectors.Spec {
	return []connectors.Spec{
		{
			ID:        "ncbi-protein",
			Auth:      "api_key",
			Endpoints: map[string]string{"rest": "https://eutils.ncbi.nlm.nih.gov"},
		},
		{
			ID:        "ncbi-virus",
			Auth:      "api_key",
			Endpoints: map[string]string{"rest": "https://api.ncbi.nlm.nih.gov"},
		},
		{
			ID:        "pdb",
			Auth:      "none",
			Endpoints: map[string]string{"rest": "https://data.rcsb.org"},
		},
	}
}

// TestRoundTripperAttachesQueryParamForEutils proves ncbi-protein (E-utilities
// host) gets the key as a query param api_key=KEY.
func TestRoundTripperAttachesQueryParamForEutils(t *testing.T) {
	base := &recordingTransport{respBody: []byte("<GBSet/>")}
	keys := map[string]string{"ncbi-protein": "SECRET-PROTEIN"}
	rt, wrapped := newCredentialRoundTripper(base, testSpecs(), keys)
	if !wrapped {
		t.Fatal("expected wrapper to be active when a key is present")
	}

	req, _ := http.NewRequest("GET", "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=protein&id=123&retmode=xml", nil)
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	got := base.lastReq.URL.Query().Get("api_key")
	if got != "SECRET-PROTEIN" {
		t.Fatalf("api_key query param = %q, want SECRET-PROTEIN", got)
	}
	// The key must NOT be a header on this host.
	if h := base.lastReq.Header.Get("api-key"); h != "" {
		t.Fatalf("eutils host should not get an api-key header, got %q", h)
	}
	// Contract: the INPUT request must not be mutated.
	if req.URL.Query().Get("api_key") != "" {
		t.Fatal("input request was mutated (key leaked onto caller's request)")
	}
}

// TestRoundTripperScrubsKeyFromTransportError proves a query-param key embedded in
// the outbound URL can NEVER leak through a transport error string — which the
// connector wraps with %w and the MCP/REST surfaces render into the model-facing
// error envelope. Without scrubKey the key would surface verbatim. (Cross-model
// review finding.)
func TestRoundTripperScrubsKeyFromTransportError(t *testing.T) {
	keys := map[string]string{"ncbi-protein": "SECRET-PROTEIN"}
	rt, _ := newCredentialRoundTripper(errURLTransport{}, testSpecs(), keys)
	req, _ := http.NewRequest("GET", "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=protein&id=123", nil)

	_, err := rt.RoundTrip(req)
	if err == nil {
		t.Fatal("expected the transport error to propagate")
	}
	if strings.Contains(err.Error(), "SECRET-PROTEIN") {
		t.Fatalf("api key LEAKED into the transport error string: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "[redacted-api-key]") {
		t.Fatalf("expected the key to be redacted in the error, got %q", err.Error())
	}
}

// TestRoundTripperAttachesHeaderForDatasets proves ncbi-virus (Datasets host) gets
// the key as the api-key header.
func TestRoundTripperAttachesHeaderForDatasets(t *testing.T) {
	base := &recordingTransport{respBody: []byte(`{"ok":true}`)}
	keys := map[string]string{"ncbi-virus": "SECRET-VIRUS"}
	rt, _ := newCredentialRoundTripper(base, testSpecs(), keys)

	req, _ := http.NewRequest("GET", "https://api.ncbi.nlm.nih.gov/datasets/v2/virus/accession/NC_045512.2/dataset_report", nil)
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	if h := base.lastReq.Header.Get("api-key"); h != "SECRET-VIRUS" {
		t.Fatalf("api-key header = %q, want SECRET-VIRUS", h)
	}
	if q := base.lastReq.URL.Query().Get("api_key"); q != "" {
		t.Fatalf("datasets host should not get an api_key query param, got %q", q)
	}
}

// TestRoundTripperNoKeyForAuthNoneHost proves a request to a non-keyed (auth:none)
// host is passed through untouched even when other sources have keys.
func TestRoundTripperNoKeyForAuthNoneHost(t *testing.T) {
	base := &recordingTransport{respBody: []byte("{}")}
	keys := map[string]string{"ncbi-protein": "SECRET", "ncbi-virus": "SECRET2"}
	rt, _ := newCredentialRoundTripper(base, testSpecs(), keys)

	req, _ := http.NewRequest("GET", "https://data.rcsb.org/rest/v1/core/entry/4HHB", nil)
	if _, err := rt.RoundTrip(req); err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	if q := base.lastReq.URL.Query().Get("api_key"); q != "" {
		t.Fatalf("auth:none host got an api_key query param %q", q)
	}
	if h := base.lastReq.Header.Get("api-key"); h != "" {
		t.Fatalf("auth:none host got an api-key header %q", h)
	}
}

// TestRoundTripperInactiveWithoutKeys proves the wrapper reports inactive (and
// returns the base transport unwrapped) when no keyed source has a key — the
// behavior is then byte-identical to having no wrapper at all.
func TestRoundTripperInactiveWithoutKeys(t *testing.T) {
	base := &recordingTransport{respBody: []byte("{}")}
	rt, wrapped := newCredentialRoundTripper(base, testSpecs(), map[string]string{})
	if wrapped {
		t.Fatal("wrapper should be inactive when no key is present")
	}
	if rt != http.RoundTripper(base) {
		t.Fatal("inactive wrapper must return the base transport unchanged")
	}
}

// TestHashPurityRawBytesIdenticalWithAndWithoutKey is the hash-purity regression.
// The bytes that become RawRecord.Raw are the RESPONSE body; the key only ever
// touches the outbound REQUEST. This drives the same retrieval through the
// credential RoundTripper with and without a key and asserts the response body
// (and its SHA-256) is byte-identical — the key never reaches Raw.
func TestHashPurityRawBytesIdenticalWithAndWithoutKey(t *testing.T) {
	const rawBody = `<GBSet><GBSeq><GBSeq_accession-version>NP_001.1</GBSeq_accession-version></GBSeq></GBSet>`

	read := func(keys map[string]string) ([]byte, string) {
		base := &recordingTransport{respBody: []byte(rawBody)}
		rt, _ := newCredentialRoundTripper(base, testSpecs(), keys)
		client := &http.Client{Transport: rt}
		req, _ := http.NewRequest("GET", "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=protein&id=1&retmode=xml", nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("client.Do: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		sum := sha256.Sum256(b)
		return b, string(sum[:])
	}

	withoutBytes, withoutHash := read(map[string]string{})
	withBytes, withHash := read(map[string]string{"ncbi-protein": "SECRET"})

	if !bytes.Equal(withoutBytes, withBytes) {
		t.Fatalf("RawRecord bytes differ with vs without key:\n without=%q\n with=%q", withoutBytes, withBytes)
	}
	if withoutHash != withHash {
		t.Fatal("per-record hash differs with vs without key — key leaked into the hash path")
	}
	// Sanity: the key DID change the outbound URL (so the test is actually
	// exercising attachment, not a no-op path).
	baseWith := &recordingTransport{respBody: []byte(rawBody)}
	rt, _ := newCredentialRoundTripper(baseWith, testSpecs(), map[string]string{"ncbi-protein": "SECRET"})
	req, _ := http.NewRequest("GET", "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=protein&id=1&retmode=xml", nil)
	_, _ = rt.RoundTrip(req)
	if !strings.Contains(baseWith.lastURL, "api_key=SECRET") {
		t.Fatalf("expected key on the outbound URL, got %q", baseWith.lastURL)
	}
}

// TestApplyKeyedRPSOnlyWithKey proves the rps ceiling bump is applied to a keyed
// source ONLY when a key is present, and is left untouched otherwise.
func TestApplyKeyedRPSOnlyWithKey(t *testing.T) {
	specs := []connectors.Spec{
		{ID: "ncbi-protein", Auth: "api_key", UpstreamLimit: connectors.UpstreamLimit{RPS: 3, Burst: 3}},
		{ID: "ncbi-virus", Auth: "api_key", UpstreamLimit: connectors.UpstreamLimit{RPS: 5, Burst: 5}},
		{ID: "pdb", Auth: "none", UpstreamLimit: connectors.UpstreamLimit{RPS: 20, Burst: 20}},
	}

	// No keys -> identical rps.
	noKey := applyKeyedRPS(specs, map[string]string{})
	for i := range noKey {
		if noKey[i].UpstreamLimit.RPS != specs[i].UpstreamLimit.RPS {
			t.Fatalf("%s rps changed without a key: %d -> %d", specs[i].ID, specs[i].UpstreamLimit.RPS, noKey[i].UpstreamLimit.RPS)
		}
	}

	// Key for ncbi-protein only -> only its rps lifts to 10; the others unchanged.
	keyed := applyKeyedRPS(specs, map[string]string{"ncbi-protein": "K"})
	got := map[string]int{}
	for _, s := range keyed {
		got[s.ID] = s.UpstreamLimit.RPS
	}
	if got["ncbi-protein"] != 10 {
		t.Fatalf("ncbi-protein rps with key = %d, want 10", got["ncbi-protein"])
	}
	if got["ncbi-virus"] != 5 {
		t.Fatalf("ncbi-virus rps without key = %d, want 5 (unchanged)", got["ncbi-virus"])
	}
	if got["pdb"] != 20 {
		t.Fatalf("pdb rps = %d, want 20 (unchanged)", got["pdb"])
	}

	// Burst keeps pace with the lifted rps.
	for _, s := range keyed {
		if s.ID == "ncbi-protein" && s.UpstreamLimit.Burst < 10 {
			t.Fatalf("ncbi-protein burst = %d, want >= 10", s.UpstreamLimit.Burst)
		}
	}

	// The input specs must be untouched (a fresh copy is returned).
	if specs[0].UpstreamLimit.RPS != 3 {
		t.Fatal("applyKeyedRPS mutated the input specs")
	}
}

// TestResolveKeysPrecedence proves explicit > env > file precedence, and that the
// shared "ncbi" alias resolves onto BOTH NCBI sources while a per-source override
// wins for that source.
func TestResolveKeysPrecedence(t *testing.T) {
	specs := testSpecs()

	// Fake env: only the alias env is set.
	env := func(k string) string {
		if k == "PINAKES_NCBI_API_KEY" {
			return "ENV-NCBI"
		}
		return ""
	}

	// Alias env resolves onto both NCBI sources.
	got := resolveKeys(specs, nil, nil, env)
	if got["ncbi-protein"] != "ENV-NCBI" || got["ncbi-virus"] != "ENV-NCBI" {
		t.Fatalf("alias env did not fan out to both sources: %v", got)
	}

	// File supplies a per-source override; env (alias) still wins over file (alias),
	// but a per-source FILE key beats the alias-env? No: env outranks file. So set a
	// per-source ENV to confirm per-source env beats alias env.
	env2 := func(k string) string {
		switch k {
		case "PINAKES_NCBI_API_KEY":
			return "ENV-NCBI"
		case "PINAKES_NCBI_PROTEIN_API_KEY":
			return "ENV-PROTEIN"
		}
		return ""
	}
	got = resolveKeys(specs, nil, nil, env2)
	if got["ncbi-protein"] != "ENV-PROTEIN" {
		t.Fatalf("per-source env should win over alias env: got %q", got["ncbi-protein"])
	}
	if got["ncbi-virus"] != "ENV-NCBI" {
		t.Fatalf("ncbi-virus should still take the alias env: got %q", got["ncbi-virus"])
	}

	// Explicit beats env beats file.
	explicit := map[string]string{"ncbi-protein": "EXPLICIT-PROTEIN"}
	fileKeys := map[string]string{"ncbi": "FILE-NCBI", "ncbi-virus": "FILE-VIRUS"}
	got = resolveKeys(specs, explicit, fileKeys, env2)
	if got["ncbi-protein"] != "EXPLICIT-PROTEIN" {
		t.Fatalf("explicit should win: got %q", got["ncbi-protein"])
	}
	// ncbi-virus has no explicit and a per-source env? env2 only sets protein env +
	// alias env. Alias env (ENV-NCBI) outranks the file values.
	if got["ncbi-virus"] != "ENV-NCBI" {
		t.Fatalf("ncbi-virus should take alias env over file: got %q", got["ncbi-virus"])
	}

	// File-only path: with no env and no explicit, the file alias fans out and a
	// per-source file override wins for its source.
	got = resolveKeys(specs, nil, fileKeys, func(string) string { return "" })
	if got["ncbi-protein"] != "FILE-NCBI" {
		t.Fatalf("ncbi-protein should take the file alias: got %q", got["ncbi-protein"])
	}
	if got["ncbi-virus"] != "FILE-VIRUS" {
		t.Fatalf("per-source file override should win: got %q", got["ncbi-virus"])
	}
}

// TestRedactKeyNeverRevealsValue proves redaction never prints the secret.
func TestRedactKeyNeverRevealsValue(t *testing.T) {
	const secret = "abcdef0123456789"
	red := redactKey(secret)
	if strings.Contains(red, secret) {
		t.Fatalf("redacted form %q contains the full secret", red)
	}
	if !strings.HasSuffix(red, "6789") {
		t.Fatalf("redacted form %q should end with the last 4 chars", red)
	}
	if redactKey("") != "" {
		t.Fatal("empty key should redact to empty")
	}
}

// ensure url import is used (defensive against refactors).
var _ = url.Values{}
