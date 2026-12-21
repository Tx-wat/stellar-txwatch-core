.PHONY: test clippy fmt build docker docs docs-check schema

test:
	cargo test --all

clippy:
	cargo clippy --all-targets --all-features -- -D warnings

fmt:
	cargo fmt --all

build:
	cargo build --release

docker:
	docker build -t txwatch .

DOCS_GEN_DIR := docs/generated
DOCS_GEN_TMP := $(shell mktemp -d)

docs:
	@mkdir -p $(DOCS_GEN_DIR)
	cargo run --quiet -- list-rules --format markdown > $(DOCS_GEN_DIR)/rule-types.md
	cargo run --quiet -- schema export --format markdown > $(DOCS_GEN_DIR)/payload-fields.md
	cargo run --quiet -- config defaults --format markdown > $(DOCS_GEN_DIR)/config-defaults.md

docs-check:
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