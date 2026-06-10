package governor

import (
	"testing"
	"time"

	"github.com/pinakes/pinakes/connectors"
)

// Config plumbing: defaults, validation, the spec bridge, and the tier/priority
// value semantics the fair-queuing scheme relies on.

func TestTier_WeightsAndReserve(t *testing.T) {
	if Free.Weight() != 1 || Paid.Weight() != 4 || Enterprise.Weight() != 8 {
		t.Fatalf("tier weights must be 1/4/8, got %d/%d/%d", Free.Weight(), Paid.Weight(), Enterprise.Weight())
	}
	if Free.drawsReserve() {
		t.Fatal("Free must NEVER draw from the paid reserve")
	}
	if !Paid.drawsReserve() || !Enterprise.drawsReserve() {
		t.Fatal("Paid and Enterprise must draw from the reserve")
	}
	if Free.String() != "free" || Paid.String() != "paid" || Enterprise.String() != "enterprise" {
		t.Fatal("tier String tokens wrong")
	}
}

func TestPriority_String(t *testing.T) {
	if Interactive.String() != "interactive" || Batch.String() != "batch" {
		t.Fatalf("priority String tokens wrong: %q %q", Interactive.String(), Batch.String())
	}
}

func TestSourceConfig_WithDefaults(t *testing.T) {
	c := SourceConfig{SourceID: "s"}.withDefaults()
	if c.Burst < 1 {
		t.Fatal("burst must default to >= 1")
	}
	if c.On429 != "backoff" {
		t.Fatalf("On429 must default to backoff (DECISIONS F7), got %q", c.On429)
	}
	if c.Adaptive != DefaultAdaptiveConfig {
		t.Fatal("zero adaptive config must fill from DefaultAdaptiveConfig")
	}
	if c.Breaker != DefaultBreakerConfig {
		t.Fatal("zero breaker config must fill from DefaultBreakerConfig")
	}
}

func TestSourceConfig_Validate(t *testing.T) {
	if err := (SourceConfig{}).validate(); err == nil {
		t.Fatal("empty SourceID must be rejected")
	}
	if err := (SourceConfig{SourceID: "s", ReserveFraction: 1.0}).validate(); err == nil {
		t.Fatal("ReserveFraction must be in [0,1); 1.0 must be rejected")
	}
	if err := (SourceConfig{SourceID: "s", ReserveFraction: -0.1}).validate(); err == nil {
		t.Fatal("negative ReserveFraction must be rejected")
	}
	if err := (SourceConfig{SourceID: "s", On429: "nonsense"}).validate(); err == nil {
		t.Fatal("invalid On429 must be rejected")
	}
	if err := (SourceConfig{SourceID: "s", On429: "backoff", ReserveFraction: 0.25}).validate(); err != nil {
		t.Fatalf("a valid config must pass, got %v", err)
	}
}

func TestSourceConfig_HasPublishedLimitAndProvisional(t *testing.T) {
	pub := SourceConfig{SourceID: "ncbi", RPS: 10}.withDefaults()
	if !pub.HasPublishedLimit() || pub.provisionalRPS() != 10 {
		t.Fatalf("published source: HasPublishedLimit and provisionalRPS=10 expected, got %v / %g", pub.HasPublishedLimit(), pub.provisionalRPS())
	}
	unp := SourceConfig{SourceID: "uniprot", RPS: 0}.withDefaults()
	if unp.HasPublishedLimit() {
		t.Fatal("RPS<=0 must report no published limit")
	}
	if unp.provisionalRPS() != DefaultAdaptiveConfig.UnpublishedSeedRPS {
		t.Fatalf("unpublished provisional must be the seed %g, got %g", DefaultAdaptiveConfig.UnpublishedSeedRPS, unp.provisionalRPS())
	}
}

func TestFromSpec_BridgesConnectorSpec(t *testing.T) {
	s := connectors.Spec{
		ID: "ensembl",
		UpstreamLimit: connectors.UpstreamLimit{
			RPS:   15,
			Burst: 5,
			On429: "backoff",
		},
	}
	c := FromSpec(s, 0.25)
	if c.SourceID != "ensembl" || c.RPS != 15 || c.Burst != 5 || c.On429 != "backoff" || c.ReserveFraction != 0.25 {
		t.Fatalf("FromSpec must copy the upstream_limit + reserve faithfully, got %+v", c)
	}
}

func TestAdaptiveConfig_WithDefaultsFillsZeros(t *testing.T) {
	got := (AdaptiveConfig{}).withDefaults()
	if got != DefaultAdaptiveConfig {
		t.Fatalf("zero AdaptiveConfig must equal DefaultAdaptiveConfig, got %+v", got)
	}
	// A partial override keeps its set field and fills the rest.
	part := AdaptiveConfig{BackoffFactor: 0.9}.withDefaults()
	if part.BackoffFactor != 0.9 || part.MinRPS != DefaultAdaptiveConfig.MinRPS {
		t.Fatalf("partial override must keep set fields and default the rest, got %+v", part)
	}
	// An out-of-range BackoffFactor is rejected back to the default.
	bad := AdaptiveConfig{BackoffFactor: 1.5}.withDefaults()
	if bad.BackoffFactor != DefaultAdaptiveConfig.BackoffFactor {
		t.Fatalf("out-of-range BackoffFactor must revert to default, got %g", bad.BackoffFactor)
	}
}

func TestBreakerConfig_WithDefaultsFillsZeros(t *testing.T) {
	got := (BreakerConfig{}).withDefaults()
	if got != DefaultBreakerConfig {
		t.Fatalf("zero BreakerConfig must equal DefaultBreakerConfig, got %+v", got)
	}
	part := BreakerConfig{OpenFor: 30 * time.Second}.withDefaults()
	if part.OpenFor != 30*time.Second || part.FailureThreshold != DefaultBreakerConfig.FailureThreshold {
		t.Fatalf("partial override must keep set fields and default the rest, got %+v", part)
	}
}
