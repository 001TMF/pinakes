package provider

import (
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/pinakes/pinakes/connectors"
)

// credAttach describes HOW a resolved api_key is attached to an outbound request
// for one source. The two NCBI sources differ: E-utilities takes the key as a
// query parameter (api_key=KEY), the Datasets v2 API takes it as a header
// (api-key: KEY). A source may carry both (none do today) — both are applied.
type credAttach struct {
	// queryParam, if non-empty, is the query-string key the api_key is set under.
	queryParam string
	// header, if non-empty, is the request header the api_key is set under.
	header string
}

// attachByHost is the per-host, source-aware attachment table. The keys are bare
// hosts (no scheme, no port) taken from each keyed spec's endpoint base. NCBI's
// two sources live on two distinct hosts, so a host uniquely identifies a source.
//
// FREEZE/HASH-PURITY: this is the ONLY place an api_key is ever written onto a
// request, and it writes ONLY onto the OUTBOUND *http.Request — never onto the
// connector, its URL builders, the RawRecord, the logical hash, the manifest, or
// a snapshot. See engine/contract/doc.go invariant 1: an api_key is a transient
// credential in the same excluded class as cursors and response headers.
var attachByHost = map[string]credAttach{
	// ncbi-protein — E-utilities. NCBI documents the key as a query parameter.
	"eutils.ncbi.nlm.nih.gov": {queryParam: "api_key"},
	// ncbi-virus — NCBI Datasets v2. The Datasets API takes the key as a header.
	"api.ncbi.nlm.nih.gov": {header: "api-key"},
}

// credentialRoundTripper is a source-aware http.RoundTripper that attaches a
// resolved per-source api_key to the OUTBOUND request and nothing else. The
// connectors share one *http.Client, so the source a given request belongs to is
// derived from the request HOST, matched against hostToSource (built from the
// loaded specs at construction). The key is attached ONLY when the matched
// source's spec declares auth=="api_key" AND a key is loaded for it.
//
// The base RoundTripper does the actual transport; this wrapper only mutates a
// CLONE of the request before delegating, honoring the RoundTripper contract that
// the input request must not be modified.
type credentialRoundTripper struct {
	base http.RoundTripper
	// hostToSource maps a bare request host to the source id that owns it.
	hostToSource map[string]string
	// keys is the resolved per-source key map (sourceID -> key). A source absent
	// here (or present with an empty value) gets no key attached.
	keys map[string]string
}

// newCredentialRoundTripper builds the wrapper from the loaded specs and the
// resolved keys. base is the transport to delegate to (http.DefaultTransport when
// nil). It indexes ONLY sources whose spec declares auth=="api_key" and for which
// a non-empty key is resolved — every other source's requests pass straight
// through untouched, so behavior is byte-identical to no wrapper at all.
//
// It returns (base, false) when there is nothing to attach (no keyed source has a
// key), so the caller can skip wrapping entirely and keep the default transport.
func newCredentialRoundTripper(base http.RoundTripper, specs []connectors.Spec, keys map[string]string) (http.RoundTripper, bool) {
	if base == nil {
		base = http.DefaultTransport
	}
	hostToSource := make(map[string]string)
	active := false
	for _, s := range specs {
		if s.Auth != "api_key" {
			continue
		}
		if keys[s.ID] == "" {
			continue
		}
		host := endpointHost(s)
		if host == "" {
			continue
		}
		hostToSource[host] = s.ID
		active = true
	}
	if !active {
		return base, false
	}
	return &credentialRoundTripper{
		base:         base,
		hostToSource: hostToSource,
		keys:         keys,
	}, true
}

// endpointHost extracts the bare host (no scheme, no port) from a spec's endpoint
// base. It prefers the "rest" endpoint (every keyed source today is REST); if a
// spec ever exposes only another protocol, the first endpoint in sorted-key order
// is used so the choice is deterministic.
func endpointHost(s connectors.Spec) string {
	raw := s.Endpoints["rest"]
	if raw == "" {
		keys := make([]string, 0, len(s.Endpoints))
		for k := range s.Endpoints {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) > 0 {
			raw = s.Endpoints[keys[0]]
		}
	}
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

// RoundTrip implements http.RoundTripper. It identifies the source by the request
// host, and — only for a keyed source — clones the request and attaches the key
// per attachByHost (query param and/or header), then delegates to the base
// transport. A request whose host is not a keyed source is passed through
// unmodified, so no key ever leaks to a non-keyed host.
func (c *credentialRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	host := ""
	if req.URL != nil {
		host = req.URL.Hostname()
	}
	src, ok := c.hostToSource[host]
	if !ok {
		return c.base.RoundTrip(req)
	}
	key := c.keys[src]
	att, hasAtt := attachByHost[host]
	if key == "" || !hasAtt {
		return c.base.RoundTrip(req)
	}

	// Clone before mutating: the RoundTripper contract forbids modifying the input
	// request. http.Request.Clone deep-copies the URL and the header map.
	out := req.Clone(req.Context())

	if att.queryParam != "" {
		q := out.URL.Query()
		q.Set(att.queryParam, key)
		out.URL.RawQuery = q.Encode()
	}
	if att.header != "" {
		if out.Header == nil {
			out.Header = make(http.Header)
		}
		out.Header.Set(att.header, key)
	}

	resp, err := c.base.RoundTrip(out)
	// SCRUB the key from any returned error. For a query-param source (E-utilities)
	// the key is embedded in out.URL, and net/http transport errors can carry the
	// request URL — which the connector then wraps with %w and the surfaces render
	// into the model-facing error envelope. The RoundTripper is the one place that
	// added the key, so it owns removing it from errors. (Cross-model review finding.)
	return resp, scrubKey(err, key)
}

// scrubKey returns an error whose message has every occurrence of the secret key
// replaced with a redaction marker, so a credential embedded in a transport error
// (e.g. the request URL of a query-param source) can never reach a log, an error
// string, or the model-facing error surface. In the common case (key absent from
// the message) the original error is returned unchanged, preserving its
// type/wrapping chain; only when the secret is actually present is it replaced
// (a transport failure only needs its scrubbed message). A nil error or empty key
// is returned unchanged.
func scrubKey(err error, key string) error {
	if err == nil || key == "" {
		return err
	}
	msg := err.Error()
	if !strings.Contains(msg, key) {
		return err
	}
	return errors.New(strings.ReplaceAll(msg, key, "[redacted-api-key]"))
}

// redactKey renders a key for human display without exposing it: a short prefix
// hint plus the last four characters, e.g. "ncbi…1f4a". A key too short to redact
// safely is shown entirely as dots. It is the ONLY rendering the CLI uses unless
// the user passes --reveal.
func redactKey(key string) string {
	if key == "" {
		return ""
	}
	if len(key) <= 4 {
		return strings.Repeat("•", len(key))
	}
	return "…" + key[len(key)-4:]
}
