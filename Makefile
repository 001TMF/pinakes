# Pinakes — developer + CI task runner.
#
# Every gate CI enforces is a target here, so `make ci` locally IS the gate that
# guards the determinism moat. Thin wrappers over the Go toolchain + goreleaser;
# no magic. Requires Go 1.26+.

GO      ?= go
BINARY  ?= pinakes

# Version metadata stamped into `pinakes version` for LOCAL builds (releases are
# stamped by goreleaser instead). Degrades gracefully outside a git checkout.
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | sort \
		| awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the pinakes binary into ./pinakes
	$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/pinakes

.PHONY: install
install: ## go install pinakes into GOBIN
	$(GO) install -trimpath -ldflags '$(LDFLAGS)' ./cmd/pinakes

.PHONY: gen
gen: ## Regenerate surface descriptors from the frozen IDL
	$(GO) run ./cmd/pinakes-gen

.PHONY: gen-check
gen-check: ## Fail if generated surface descriptors are stale (IDL drift guard)
	$(GO) run ./cmd/pinakes-gen -check

.PHONY: fmt
fmt: ## Format all Go code in place
	gofmt -w .

.PHONY: fmt-check
fmt-check: ## Fail if any Go file is not gofmt-clean
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "These files are not gofmt-clean:"; echo "$$unformatted"; exit 1; \
	fi

.PHONY: vet
vet: ## Run go vet
	$(GO) vet ./...

.PHONY: test
test: ## Run the full suite with the race detector (offline)
	$(GO) test ./... -race -count=1

.PHONY: test-short
test-short: ## Run the fast (non-race) suite
	$(GO) test ./... -count=1

.PHONY: lint
lint: fmt-check vet ## gofmt-check + go vet

.PHONY: vuln
vuln: ## Scan for known-vulnerable dependencies (pinned, matches CI)
	$(GO) run golang.org/x/vuln/cmd/govulncheck@v1.3.0 ./...

.PHONY: ci
ci: fmt-check vet gen-check build test vuln ## The CI determinism + vuln gate, runnable locally
	@# Mirrors ci.yml's build-test + govulncheck jobs. (The go.mod-tidy cleanliness
	@# check is CI-only — run `make tidy` locally before committing.)

.PHONY: snapshot
snapshot: ## Build an unsigned local release snapshot (no publish)
	goreleaser release --snapshot --clean --skip=sign,sbom

.PHONY: release-check
release-check: ## Validate the goreleaser config
	goreleaser check

.PHONY: tidy
tidy: ## Tidy go.mod / go.sum
	$(GO) mod tidy

.PHONY: clean
clean: ## Remove build artifacts
	rm -f $(BINARY)
	rm -rf dist/
