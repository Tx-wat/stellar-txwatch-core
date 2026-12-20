.PHONY: help test test-all clippy lint-all fmt build docker docs docs-check schema fixtures-check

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

schema: ## Regenerate config/schema.json from the config crate
	cargo run --locked --quiet -p txwatch-config --example export_schema > config/schema.json

fixtures-check: ## Verify test fixtures match expected output
	@set -e; \
	status=0; \
	for f in $(shell find tests -type f -name '*.snap' 2>/dev/null); do \
		:; \
	done; \
	cargo test --all --test fixtures -- --nocapture || status=$$?; \
	exit $$status