# Contributing to stellar-txwatch-core

## Local Development with Docker Compose

### Prerequisites

- Docker and Docker Compose installed

### Getting started

Start the full stack (txwatch + webhook echo server):

```bash
docker compose up
```

This runs:
- **txwatch** — the main polling service (configured to watch the example contract)
- **webhook** — a local echo server listening on `http://localhost:8080` that logs all incoming POST requests

### Viewing webhook payloads

All webhook calls from txwatch are logged by the echo server. Watch the output in your terminal:

```
webhook   | {"timestamp":"2025-02-28T...", "method":"POST", "url":"/webhook", "body":{...}}
```

You can also inspect payloads by manually curling the webhook:

```bash
curl -X POST http://localhost:8080/webhook -H "Content-Type: application/json" -d '{"test": "payload"}'
```

### Editing the config

To watch a different contract or change alert rules:

1. Edit `config/example.toml`
2. Restart the stack: `docker compose down && docker compose up`

### Stopping the stack

```bash
docker compose down
```

### Signed + gzip receiver profile (HMAC verification)

To rehearse the full webhook delivery contract locally — HMAC-SHA256 signature
verification and gzip-compressed bodies — start the stack with the `signed`
profile:

```bash
WEBHOOK_SECRET=dev-secret docker compose --profile signed up
```

This starts the same **txwatch** service plus a verifying receiver variant
(the Node example receiver) that:

- reads the shared secret from the `WEBHOOK_SECRET` environment variable,
- verifies the `X-TxWatch-Signature` HMAC header on every delivery, and
- decompresses gzip bodies when `webhook_compress = true`.

The profile's config block mirrors the documented contract:

```toml
webhook_url      = "http://receiver:8081/webhook"
webhook_secret   = "${WEBHOOK_SECRET}"
webhook_compress = true
```

#### Smoke run

1. Start the profile (see command above) and wait for the receiver to log
   `receiver listening on :8081`.
2. Trigger a delivery — either wait for the next matching transaction on the
   watched contract, or send a test payload:

   ```bash
   curl -X POST http://localhost:8081/webhook \
     -H "Content-Type: application/json" \
     -H "Content-Encoding: gzip" \
     --data-binary @<(printf '{"test":"payload"}' | gzip)
   ```

3. Confirm the receiver logs a verified delivery, e.g.:

   ```
   receiver | signature verified (HMAC-SHA256) — decompressed 42 bytes
   receiver | {"timestamp":"...","method":"POST","url":"/webhook","body":{...}}
   ```

A delivery that fails signature verification is logged as
`signature mismatch — rejected` and returns HTTP 401, so a green smoke run
proves both the compression and signing paths end to end.

Stop the profile with:

```bash
docker compose --profile signed down
```

---

## Sister repos

| Repo | Description |
|------|-------------|
| [stellar-txwatch-web](https://github.com/Veritas-Vaults-Network/stellar-txwatch-web) | Web dashboard for alert history |
| [stellar-txwatch-contracts](https://github.com/Veritas-Vaults-Network/stellar-txwatch-contracts) | Example Soroban contracts to monitor |

---

## Devcontainer / one-click development environment

The repository ships a [`.devcontainer/devcontainer.json`](.devcontainer/devcontainer.json)
configuration so you can get a fully working Rust development environment
without installing anything locally.

### Opening the devcontainer

- **GitHub Codespaces:** click *Code → Codespaces → Create codespace on main*
  on the repository page. The container is built and configured automatically.
- **VS Code (local):** install the
  [Dev Containers extension](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers),
  open the repository folder, and run *Dev Containers: Reopen in Container*
  from the command palette (`Ctrl+Shift+P` / `Cmd+Shift+P`).

The container is based on the official `rust:latest` image.

### What it installs

- **Rust toolchain** (stable, from the base image)
- **clippy** and **rustfmt** components (installed via the post-create command
  `rustup component add clippy rustfmt`)
- **VS Code extensions:**
  - [`rust-analyzer`](https://marketplace.visualstudio.com/items?itemName=rust-lang.rust-analyzer) — language server, completion, inline errors
  - [`vadimcn.vscode-lldb`](https://marketplace.visualstudio.com/items?itemName=vadimcn.vscode-lldb) (CodeLLDB) — native debugger
  - [`tamasfe.even-better-toml`](https://marketplace.visualstudio.com/items?itemName=tamasfe.even-better-toml) — TOML syntax highlighting and validation for config files

### Building and testing inside the container

Open a terminal in the container (VS Code: *Terminal → New Terminal*) and run:

```bash
cargo build --workspace
cargo test --workspace
cargo clippy -- -D warnings
cargo fmt --check
```

These are the same commands CI runs, so a green run locally means a green PR.

---

## Local dev setup

### 1. Rust toolchain

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
rustup update stable
```

Requires Rust stable ≥ 1.75.

### 2. Clone and build

```bash
git clone https://github.com/Veritas-Vaults-Network/stellar-txwatch-core
cd stellar-txwatch-core
cargo build
```

### 3. Validate the example config

```bash
cargo run -p txwatch -- --config config/example.toml validate
```

### 4. Get a testnet contract to watch

The easiest way is to deploy one of the contracts from
[stellar-txwatch-contracts](https://github.com/Veritas-Vaults-Network/stellar-txwatch-contracts),
or use any existing Soroban contract on Testnet.

You can find active testnet contracts on the
[Stellar Expert Testnet explorer](https://stellar.expert/explorer/testnet).

Copy the contract's C-address (56 characters, starts with `C`) into your config:

```toml
[[contracts]]
label       = "My Test Contract"
contract_id = "CXXX..."   # paste your contract address here
network     = "testnet"
webhook_url = "https://webhook.site/your-unique-id"  # use webhook.site for testing
```

### 5. Start watching

```bash
RUST_LOG=debug cargo run -p txwatch -- --config config/my-config.toml watch
```

---

## Running Tests

```bash
cargo test --workspace
```

### Makefile targets

The `Makefile` wraps the same commands CI runs so you can reproduce checks
locally with one command. Run `make help` to list every target with a one-line
description.

| Target | What it does |
|--------|--------------|
| `make help` | Print all targets with one-line descriptions |
| `make schema` | Regenerate `config/schema.json` from the config types |
| `make docs` | Regenerate the alert-rule tables and payload field lists |
| `make docs-check` | Verify committed docs snippets match regenerated output (CI parity) |
| `make fixtures-check` | Verify payload golden fixtures match the current payload shape |
| `make lint-all` | `cargo fmt --check` plus `cargo clippy` with all features and no features |
| `make test-all` | `cargo test` mirroring the CI feature flags |

Each target is a thin wrapper around the underlying tool and exits with that
tool's status, so a non-zero exit means the same failure CI would report.
=======

This runs all tests across all crates. For testing a specific crate:

```bash
cargo test -p txwatch-config
cargo test -p txwatch-rules
cargo test -p txwatch-notifier
cargo test -p txwatch-poller   # includes integration tests
```

Add `-- --nocapture` to see log output while tests run.

## Configuration schema

`config/schema.json` is generated from the configuration types with `schemars`.
If you change configuration fields, Serde attributes, or schema descriptions,
regenerate this file from the repository root:

```bash
make schema
```

`make schema` runs the export example below and formats the output, producing
byte-stable JSON across repeated runs:

```bash
cargo run --locked --quiet -p txwatch-config --example export_schema > config/schema.json
```

The example uses the same `AppConfig::json_schema()` helper as `txwatch schema`.
It builds only the configuration crate. Do not edit the generated JSON by hand.

Run the focused schema tests:

```bash
cargo test --locked -p txwatch-config --test schema
```

CI runs these tests in the `config-schema` job. The snapshot test fails if the
generated schema differs from `config/schema.json`. The same job also builds the
CLI, runs `txwatch schema`, and diffs the output against the committed
`config/schema.json`; any drift fails CI with the diff and a hint to run
`make schema`. Review the schema changes and include the regenerated file in
your pull request.

Run the command tests when the CLI builds:

```bash
cargo test --locked -p txwatch --test schema
```

## Generated documentation

The alert-rule tables and payload field lists in `README.md` and
`docs/alert-rules.md` are **generated**, not hand-maintained. They are produced
from the `list-rules` catalogue command output and the payload golden fixtures.
Do not edit these tables by hand — any manual edit will be overwritten and will
fail CI.

Regenerate the documentation snippets from the repository root:

```bash
make docs
```

Verify that the committed snippets match the regenerated output (this is what
CI runs):

```bash
make docs-check
```

If `make docs-check` fails, run `make docs` and commit the updated files
together with your change. CI fails on drift between the committed snippets and
the regenerated output.

## Fuzzing

Fuzz targets live under `fuzz/` and are driven by
[`.github/workflows/fuzz.yml`](.github/workflows/fuzz.yml). The workflow runs in
two modes:

- **Pull requests:** a short smoke run of every committed target (small
  `-runs` budget) so regressions are caught before merge.
- **Scheduled (weekly):** a longer run of every committed target, with crash
  inputs uploaded as artifacts.

### Running fuzz targets locally

Install [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz) once:

```bash
cargo install cargo-fuzz --locked
```

Then run a target from the repository root (for example `from_horizon`):

```bash
cargo +nightly fuzz run from_horizon -- -runs=10000
```

Use a small `-runs` budget for a quick smoke check and a larger one for a
soak run. Any crash input is written to `fuzz/artifacts/<target>/`; reproduce
it with:

```bash
cargo +nightly fuzz run from_horizon fuzz/artifacts/from_horizon/<crash-file>
```

### Artifacts and retention

When a fuzz job fails, the workflow uploads the corpus and crash inputs from
`fuzz/artifacts/` (and the generated corpus under `fuzz/corpus/`) as a workflow
artifact named `fuzz-artifacts-<target>`. Artifacts are retained for **30
days**; download them from the failed run's *Summary → Artifacts* section. The
job summary also prints the exact reproducing command for each crash so you can
copy it straight into a terminal.

### Adding a new fuzz target

1. Add the target under `fuzz/fuzz_targets/<name>.rs` and register it in
   `fuzz/Cargo.toml` (`[[bin]]` with `name = "<name>"` and
   `path = "fuzz_targets/<name>.rs"`).
2. Commit the target. The workflow enumerates every target in `fuzz/Cargo.toml`
   automatically, so scheduled and PR runs pick it up with no workflow edits.
3. The job summary lists each target with its executed iteration count; confirm
   your new target appears there on the next run.
4. Run the target locally with a small `-runs` budget before opening the PR.

## Dependency checks

CI runs [cargo-deny](https://github.com/EmbarkStudios/cargo-deny) on every pull
request. It checks advisories (RustSec), licenses, banned crates, and crate
sources against [`deny.toml`](deny.toml). Run it locally before submitting a PR
when you add or update dependencies:

```bash
cargo install cargo-deny --locked   # once
cargo deny check
```

## Public API compatibility (cargo-semver-checks)

CI runs [cargo-semver-checks](https://github.com/obi1kenobi/cargo-semver-checks)
on `main` and on tags. The job compares the public API surface of the workspace
crates against the latest tagged release and publishes a report artifact.

Breaking changes to public items (for example `AlertPayload`, `dispatch_alerts`,
or `CursorMap`) fail the job. If a breaking change is intentional, add the
`breaking-approved` label to the pull request; the job is then allowed to pass
and the change is documented in the release notes.

To dry-run the check locally before opening a PR:

```bash
cargo install cargo-semver-checks --locked   # once
git fetch --tags
cargo semver-checks check-release --baseline-rev "$(git describe --tags --abbrev=0)"
```

If the command reports a breaking change you did not intend, adjust the public
API (or add a new item instead of changing an existing one). If the break is
intended, label the PR `breaking-approved` and explain the migration path in the
PR description.

## Adding Tests

### Where to put tests

- **Unit tests:** in the same file as the code under test, in a `#[cfg(test)]` module at the bottom
- **Integration tests:** in a `tests/` directory at the crate root

### Using wiremock

The project uses [wiremock](https://crates.io/crates/wiremock) to mock HTTP endpoints in integration tests — it spins up local HTTP servers that simulate Horizon and webhook endpoints without requiring network access. See `crates/poller/tests/integration.rs` for examples of how to use it.

---

## Dependency lock files

`Cargo.lock` is committed to this repository. This workspace contains both
a binary crate (`crates/cli`) and library crates, and we commit the lock
file to ensure reproducible builds of the binary.

**When submitting a pull request:**

- If you update dependencies (directly or indirectly), commit the updated `Cargo.lock`
- Use `cargo update` to update dependencies, then commit the resulting lock file
- Do not remove or exclude `Cargo.lock` from commits

This ensures all contributors and CI builds use the exact same dependency versions.

---

## How to add a new `AlertRule` type

Adding a new alert rule touches the config crate (the enum, validation, and
label/type metadata) and the rules crate (evaluation). Follow these steps in
order. Each step is in a different file.

### Step 1 — Declare the variant (`crates/config/src/lib.rs`)

Add your variant to the `AlertRule` enum. Use `#[serde(rename_all = "snake_case")]`
style naming consistent with the existing variants (e.g. `FunctionCall`,
`LargeTransfer`, `FailedTransaction`):

```rust
pub enum AlertRule {
    // ... existing variants ...
    MyNewRule { my_field: String },
}
```

### Step 2 — Validate the new fields (`crates/config/src/lib.rs`)

Add a match arm in `AlertRule::validate()`. Validation runs at startup via
`txwatch --config <file> validate`, so reject bad config early with a clear
message that names the contract label and the field path.

**Always compose the error through the contract-scoped validation helper**
(`contract_validation_error(contract_label, field_path, constraint)` in
`crates/config/src/lib.rs`) rather than writing a `bail!` message by hand. The
helper produces the normalized format:

```
contract '<label>': <field path>: <constraint>
```

For example:

```rust
AlertRule::MyNewRule { my_field } => {
    if my_field.trim().is_empty() {
        bail!(
            "{}",
            contract_validation_error(contract_label, "MyNewRule.my_field", "must not be empty")
        );
    }
}
```

Every validation failure must include the contract label, the field path, and
the constraint so operators triaging multi-contract configs can locate the
offending entry without bisecting the file. Do not interpolate the label or
field path into ad-hoc `bail!` strings.

To audit that no validation site bypasses the helper, run:

```bash
grep -rn 'bail!' crates/config/src/ | grep -v 'contract_validation_error'
```

The only acceptable matches are the helper definition itself and non-validation
`bail!` sites (e.g. I/O or parse errors that are not contract-scoped). Include
the output of this command in your PR description.

### Step 3 — Provide `label()` and `rule_type()` (`crates/config/src/lib.rs`)

Every variant must return a human-readable `label()` (used in webhook payloads
and logs) and a stable `rule_type()` string (used for filtering and the
`wrap_rule` matcher). Keep `rule_type()` values stable — they are part of the
public config/notification surface:

```rust
impl AlertRule {
    pub fn label(&self) -> String {
        match self {
            // ... existing arms ...
            AlertRule::MyNewRule { my_field } => format!("MyNewRule({my_field})"),
        }
    }

    pub fn rule_type(&self) -> &'static str {
        match self {
            // ... existing arms ...
            AlertRule::MyNewRule { .. } => "MyNewRule",
        }
    }
}
```

### Step 4 — Evaluate the rule (`crates/rules/src/lib.rs`)

Add a match arm in `eval_rule()` that returns `Ok(true)` when the transaction
matches:

```rust
AlertRule::MyNewRule { my_field } => {
    Ok(tx.function_name.as_deref() == Some(my_field.as_str()))
}
```

> Note: Adding a new `AlertRule` variant requires updating both `eval_rule()` and
> `AlertRule::label()` / `rule_type()` in `crates/config/src/lib.rs`. Rust's
> exhaustive matching helps catch missing arms, but these functions must remain
> in sync for new variants.

### Step 5 — Handle the `wrap_rule` matcher (`crates/rules/src/lib.rs`)

`eval_rule()` is **not** the only evaluation path. `eval_time_window()` also
matches on the wrapped rule's type name via `TimeWindow.wrap_rule`
(`Option<String>`), in a separate `match` on `rule_type()` strings. That match
has a `_ => Ok(true)` catch-all, so a new rule type that is not handled there
will **silently always fire** for every transaction inside the time window
(see issue #453).

For every new variant, add a matching arm to the `wrap_rule` match in
`eval_time_window()` that delegates to the same logic as `eval_rule()`:

```rust
match wrapped {
    // ... existing arms ...
    "MyNewRule" => Ok(/* the same predicate as eval_rule */),
    _ => Ok(true),
}
```

### Step 6 — Add tests

Add unit tests next to the code under test:

- **Config tests** (`crates/config/src/lib.rs` or `crates/config/tests/`):
  deserialize a TOML snippet containing the new variant, assert `validate()`
  accepts valid input and rejects invalid input, and assert `label()` /
  `rule_type()` return the expected values.
- **Rule tests** (`crates/rules/src/lib.rs`): build a `Transaction` that should
  match and one that should not, and assert `eval_rule()` returns the expected
  result. If the rule can be wrapped in a `TimeWindow`, add a test covering the
  `wrap_rule` path too.

Run the relevant crates before opening a PR:

```bash
cargo test -p txwatch-config
cargo test -p txwatch-rules
```

### Reference examples

Use the existing rules as templates — they cover the common shapes:

| Rule | Shape |
|------|-------|
| `FunctionCall` | matches on `function_name` |
| `LargeTransfer` | matches on amount threshold |
| `FailedTransaction` | matches on transaction status |

---

## Checklist: adding a new `AlertRule`

Copy this into your PR description and tick each item:

- [ ] Added the variant to the `AlertRule` enum in `crates/config/src/lib.rs`
- [ ] Added a validation arm in `AlertRule::validate()` routed through `contract_validation_error()` (label + field path + constraint)
- [ ] Ran the `bail!` grep audit and confirmed no contract-scoped validation site bypasses the helper
- [ ] Updated `AlertRule::label()` for the new variant
- [ ] Updated `AlertRule::rule_type()` with a stable string
- [ ] Added an `eval_rule()` match arm in `crates/rules/src/lib.rs`
- [ ] Added a `wrap_rule` arm in `eval_time_window()` (or confirmed it is not wrappable)
- [ ] Added config tests (deserialize, validate, label/rule_type)
- [ ] Added rule tests (matching and non-matching transactions)
- [ ] Updated `config/example.toml` if the rule is worth demonstrating
- [ ] `cargo test --workspace` and `cargo clippy -- -D warnings` pass

---

## Poller Module Ownership

The `txwatch-poller` crate is split across several files with clear ownership boundaries
to prevent merge conflicts and duplicated implementations (Issue #717).

| File | Responsibility | Review Owner |
|------|-----------------|--------------|
| `lib.rs` | Core polling orchestration, main `run_poll` loop, error handling | @chriz-cloud |
| `poller.rs` | Contract polling logic, Horizon API calls, transaction emission | @chriz-cloud |
| `cursor.rs` | Cursor persistence, `CursorMap` semantics, ledger tracking | @chriz-cloud |
| `counters.rs` | Failure reason counters, metric recording | @chriz-cloud |
| `metrics.rs` | Prometheus histogram/gauge registration, metric exports | @chriz-cloud |
| `horizon.rs` | Horizon HTTP client, response parsing, error classification | @chriz-cloud |
| `enrichment.rs` | Transaction enrichment (contract type, amounts), payload building | @chriz-cloud |

### Key responsibilities

- **Single source of truth:** Each type (e.g., `CursorMap`, `run_poll_contract`) is defined in exactly one file and exported from one module to prevent duplication.
- **Dispatch orchestration:** The polling loop in `lib.rs` dispatches to `poller.rs` for contract work, which calls `cursor.rs` for state updates.
- **Cursor state:** Only `cursor.rs` reads/writes the cursor file or manages `CursorMap` semantics. No other module creates or updates cursors.

### Pre-PR self-check

Before opening a pull request, assert that your changes follow the ownership map:

```bash
# Check that run_poll_contract is defined only once:
grep -r "fn run_poll_contract" crates/poller/src/

# Check that CursorMap is defined only once:
grep -r "pub struct CursorMap\|type CursorMap" crates/poller/src/

# Check that cursor file I/O is in cursor.rs:
grep -r "fs::read\|fs::write" crates/poller/src/ | grep -v "cursor.rs"

# If the last command returns matches, the ownership is violated.
```

---

## Checklist: Poller module changes

Before submitting a pull request that modifies `txwatch-poller`:

- [ ] Only one file defines `CursorMap` (should be `cursor.rs`)
- [ ] Only one file defines `run_poll_contract` (should be `lib.rs`)
- [ ] Only `cursor.rs` performs cursor file I/O (`fs::read`, `fs::write`)
- [ ] All new types and functions are assigned to the correct file per the ownership table
- [ ] No duplicated cursor-state logic or polling orchestration code
