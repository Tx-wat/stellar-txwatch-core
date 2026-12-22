.PHONY: test clippy fmt build docker docs docs-check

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

docs:
	@mkdir -p $(DOCS_GEN_DIR)
	cargo run --quiet -- list-rules --output markdown > $(DOCS_GEN_DIR)/rule-types.md
	cargo run --quiet -- docs-snippets --section payload-fields > $(DOCS_GEN_DIR)/payload-fields.md
	cargo run --quiet -- docs-snippets --section config-defaults > $(DOCS_GEN_DIR)/config-defaults.md

docs-check:
	@set -e; \
	tmp="$$(mktemp -d)"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	mkdir -p "$$tmp"; \
	cargo run --quiet -- list-rules --output markdown > "$$tmp/rule-types.md"; \
	cargo run --quiet -- docs-snippets --section payload-fields > "$$tmp/payload-fields.md"; \
	cargo run --quiet -- docs-snippets --section config-defaults > "$$tmp/config-defaults.md"; \
	status=0; \
	for f in rule-types.md payload-fields.md config-defaults.md; do \
		if ! diff -u "$(DOCS_GEN_DIR)/$$f" "$$tmp/$$f"; then \
			echo "docs drift detected in $(DOCS_GEN_DIR)/$$f; run 'make docs' to regenerate" >&2; \
			status=1; \
		fi; \
	done; \
	exit $$status
