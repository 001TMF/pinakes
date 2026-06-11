package gnomad

// export_test.go exposes the compile-time-FROZEN GraphQL query strings to the
// external e2e test package so its fake httpDoer can key recorded fixtures by the
// exact frozen query body (gnomAD has a single endpoint URL, so the query string
// is the route discriminator). Because these are the in-package consts, the e2e
// fixtures are wired to the SAME bytes the connector sends — if a query is ever
// edited, the e2e routes go stale and the suite fails loudly, which is the
// intended drift signal for the determinism keystone.
var (
	ListQueryForTest   = strListQuery
	DetailQueryForTest = strDetailQuery
)
