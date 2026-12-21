.PHONY: test clippy fmt build docker docs docs-check schema

help:
	@echo "Available targets:"
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

test: ## Run the test suite
	cargo test --all

test-all: ## Run tests with the flags used in CI
	cargo test --all --all-features
	cargo test --all --no-default-features

clippy: ## Run clippy with all features and deny warnings
	cargo clippy --all-targets --all-features -- -D warnings

lint-all: ## Run fmt check plus clippy with all and no default features
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings
	cargo clippy --all-targets --no-default-features -- -D warnings

fmt: ## Format the workspace
	cargo fmt --all

build: ## Build release binaries
	cargo build --release

docker: ## Build the Docker image
	docker build -t txwatch .

DOCS_GEN_DIR := docs/generated
DOCS_GEN_TMP := $(shell mktemp -d)

docs: ## Regenerate generated documentation
	@mkdir -p $(DOCS_GEN_DIR)
	cargo run --quiet -- list-rules --format markdown > $(DOCS_GEN_DIR)/rule-types.md
	cargo run --quiet -- schema export --format markdown > $(DOCS_GEN_DIR)/payload-fields.md
	cargo run --quiet -- config defaults --format markdown > $(DOCS_GEN_DIR)/config-defaults.md

docs-check: ## Verify generated docs match the current payloads/config
	@set -e; \
	tmp="$$(mktemp -d)"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	mkdir -p "$$tmp"; \
	cargo run --quiet -- list-rules --format markdown > "$$tmp/rule-types.md"; \
	cargo run --quiet -- schema export --format markdown > "$$tmp/payload-fields.md"; \
	cargo run --quiet -- config defaults --format markdown > "$$tmp/config-defaults.md"; \
	status=0; \
	for f in rule-types.md payload-fields.md config-defaults.md; do \
		if ! diff -u "$(DOCS_GEN_DIR)/$$f" "$$tmp/$$f"; then \
			echo "docs drift detected in $(DOCS_GEN_DIR)/$$f; run 'make docs' to regenerate" >&2; \
			status=1; \
		fi; \
	done; \
	exit $$status

SCHEMA_FILE := config/schema.json

schema:
	@set -e; \
	tmp="$$(mktemp)"; \
	trap 'rm -f "$$tmp"' EXIT; \
	cargo run --locked --quiet -p txwatch-config --example export_schema > "$$tmp"; \
	printf '\n' >> "$$tmp"; \
	awk 'BEGIN { blank = 0 } /^[[:space:]]*$$/ { blank++; next } { while (blank > 0) { print ""; blank-- } print } END { while (blank > 0) { print ""; blank-- } }' "$$tmp" > "$(SCHEMA_FILE)"
</｜｜DSML｜｜ parameter>
</｜｜DSML｜｜ invoke>
</｜｜DSML｜｜ calls>
