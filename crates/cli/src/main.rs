use std::{fmt, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use reqwest::Client;
use tokio::sync::{watch, RwLock};
use tracing::{info, warn};
use txwatch_config::{AppConfig, RuleEntry};

mod stream;

use txwatch_notifier::{send_webhook_once, test_payload_with_network};

/// Debounce window for config file change events.
const CONFIG_WATCH_DEBOUNCE: Duration = Duration::from_millis(250);

/// Spawns a background task that watches `path` for modifications and reloads
/// the config into `shared` on each debounced change. Parse/validation failures
/// are logged and the previous config is retained. The task exits when
/// `shutdown_rx` observes `true`.
fn spawn_config_watcher(
    path: PathBuf,
    shared: Arc<RwLock<AppConfig>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        use notify::{Event, EventKind, RecursiveMode, Watcher};

        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<()>(16);
        let mut watcher = match notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res {
                if matches!(event.kind, EventKind::Modify(_) | EventKind::Create(_)) {
                    // Non-blocking send; drop if the channel is full (already pending reload).
                    let _ = event_tx.try_send(());
                }
            }
        }) {
            Ok(w) => w,
            Err(e) => {
                warn!(error = %e, "failed to create config file watcher; hot-reload disabled");
                return;
            }
        };

        // Watch the parent directory so atomic-rename saves (common editors) are detected.
        let watch_target = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        if let Err(e) = watcher.watch(&watch_target, RecursiveMode::NonRecursive) {
            warn!(error = %e, path = %watch_target.display(), "failed to watch config directory; hot-reload disabled");
            return;
        }

        info!(path = %path.display(), "config file watcher started");

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("config file watcher shutting down");
                        break;
                    }
                }
                evt = event_rx.recv() => {
                    if evt.is_none() {
                        break;
                    }
                    // Debounce: drain any additional events that arrive within the window.
                    tokio::time::sleep(CONFIG_WATCH_DEBOUNCE).await;
                    while event_rx.try_recv().is_ok() {}

                    match AppConfig::from_file(&path) {
                        Ok(new_cfg) => {
                            let mut guard = shared.write().await;
                            *guard = new_cfg;
                            info!(path = %path.display(), "config reloaded");
                        }
                        Err(e) => {
                            #[cfg(feature = "metrics")]
                            txwatch_poller::metrics::inc_config_reload_errors();
                            warn!(error = %e, path = %path.display(), "config reload failed; keeping previous config");
                        }
                    }
                }
            }
        }
    });
}

// ── CLI definition ────────────────────────────────────────────────────────────

const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("TXWATCH_GIT_SHA"),
    " built ",
    env!("TXWATCH_BUILD_TIMESTAMP"),
    ")"
);

#[derive(Parser)]
#[command(
    name    = "txwatch",
    version = VERSION,
    disable_version_flag = true,
    about   = "Stellar Soroban contract monitor & webhook alert engine"
)]
struct Cli {
    /// Print version information and exit
    #[arg(short = 'V', long = "version", action = clap::ArgAction::Version)]
    version: Option<bool>,

    /// Path to the TOML config file [env: TXWATCH_CONFIG]
    #[arg(
        short,
        long,
        env = "TXWATCH_CONFIG",
        default_value = "config/example.toml"
    )]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print JSON Schema for AppConfig (no config file is required)
    Schema,

    /// Start the polling engine (watches all contracts in the config)
    Watch {
        /// Do not actually send webhooks; only log matched rules.
        /// Dry-run guarantee: Horizon reads are allowed, but all outbound
        /// webhook sends (including signed and compressed payloads) are
        /// prohibited.
        #[arg(long)]
        dry_run: bool,

        /// Start polling from the earliest available transaction (cursor = 0).
        /// Overrides any persisted cursor_file values for this run (does not modify the file).
        /// Warning: this may generate many alerts for historical transactions.
        #[arg(long)]
        from_beginning: bool,

        /// Run exactly one poll cycle across all contracts and exit.
        /// Useful for CI, one-shot cron jobs, or debugging without a long-running process.
        #[arg(long)]
        poll_once: bool,

        /// Optional address to bind the SSE /stream alert server (e.g. 127.0.0.1:8088)
        #[arg(long)]
        stream_addr: Option<std::net::SocketAddr>,

        /// Optional bearer token for SSE /stream endpoint authentication
        #[arg(long, env = "TXWATCH_STREAM_TOKEN")]
        stream_token: Option<String>,

        /// Only watch contracts whose label matches one of these (comma-separated)
        #[arg(long, value_delimiter = ',')]
        contracts: Option<Vec<String>>,
    },

    /// Parse and validate the config file, then print a summary
    ///
    /// Exit codes: 0 = valid config, 1 = invalid or missing config
    Validate {
        /// Send a HEAD/OPTIONS request to each webhook URL and warn on unreachable endpoints.
        #[arg(long)]
        check_webhooks: bool,

        /// GET /accounts/{contract_id} on each contract's Horizon and warn (not error)
        /// when the contract is not found on the configured network.
        #[arg(long)]
        check_contracts: bool,

        /// Output format for the summary: human-readable `text` (default) or `json`.
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        output: OutputFormat,
    },

    /// Check that the container's PID 1 process is alive
    Healthcheck,

    /// Send a test webhook payload to a URL and exit
    ///
    /// Exit codes: 0 = webhook delivered, 1 = delivery failed (unreachable or HTTP error)
    TestWebhook {
        /// The webhook URL to POST to
        #[arg(long)]
        url: String,

        /// Label to include in the test payload
        #[arg(long, default_value = "TxWatch Test")]
        label: String,

        /// Sign the payload with HMAC-SHA256 using this secret (sent as X-TxWatch-Signature)
        #[arg(long)]
        secret: Option<String>,

        /// HTTP request timeout in seconds
        #[arg(long, default_value_t = 15)]
        timeout: u64,
    },

    /// Import a contract watchlist from a JSON file and write a TOML config
    ///
    /// The JSON file must contain a top-level `contracts` array. Each entry
    /// requires `contract_id`, `label`, `network`, and `webhook_url`.
    ///
    /// Exit codes: 0 = import succeeded, 1 = invalid JSON or validation error
    Import {
        /// Path to the JSON watchlist file to import
        #[arg(long = "from", value_name = "JSON")]
        from: PathBuf,

        /// Path to write the generated TOML config to
        #[arg(long, value_name = "TOML")]
        output: PathBuf,
    },

    /// Enumerate every alert rule variant with its parameters and validation bounds
    ///
    /// Exit codes: 0 = success, 1 = docs cross-check mismatch
    ListRules {
        /// Output format: human-readable `text` table (default), `json`, or `markdown`.
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        output: OutputFormat,

        /// Diff the rule catalogue against the rule sections in docs/alert-rules.md
        /// and fail if any variant is missing from either side.
        #[arg(long)]
        check_docs: bool,

        /// Path to the alert rules documentation file used by `--check-docs`
        #[arg(long, value_name = "MARKDOWN", default_value = "docs/alert-rules.md")]
        docs: PathBuf,
    },

    /// Print a generated documentation snippet section as markdown (used by `make docs`)
    DocsSnippets {
        /// Snippet section to print
        #[arg(long)]
        section: DocsSection,
    },

    /// Export the effective (post-validation, post-env-resolution) configuration
    /// as TOML or JSON with all secrets replaced by env-var placeholders (#699)
    ///
    /// Exit codes: 0 = success, 1 = config invalid or export failed
    ConfigExport {
        /// Write output to this file instead of stdout
        #[arg(long, value_name = "FILE")]
        output: Option<PathBuf>,

        /// Emit JSON instead of TOML
        #[arg(long)]
        json: bool,
    },
}

/// Output format for the `validate` and `list-rules` subcommands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum OutputFormat {
    Text,
    Json,
    Markdown,
}

/// Documentation snippet sections emitted by `docs-snippets`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum DocsSection {
    PayloadFields,
    ConfigDefaults,
}

/// Labels for a contract's effective rules (templates are already expanded).
fn rule_labels(contract: &txwatch_config::WatchedContract) -> Vec<String> {
    contract
        .rules
        .iter()
        .map(|entry| match entry {
            RuleEntry::Inline(rule) => rule.label(),
            RuleEntry::Template(name) => format!("{name} (template)"),
        })
        .collect()
}

/// Builds the machine-readable `validate --output json` document.
fn validate_json(cfg: &AppConfig) -> serde_json::Value {
    let contracts: Vec<_> = cfg
        .contracts
        .iter()
        .map(|c| {
            serde_json::json!({
                "label": c.label,
                "contract_id": c.contract_id,
                "network": c.network.as_str(),
                "webhook_url": c.webhook_url,
                "rules": rule_labels(c),
            })
        })
        .collect();
    serde_json::json!({
        "valid": true,
        "poll_interval_seconds": cfg.poll_interval_seconds,
        "contracts": contracts,
    })
}

// ── Rule catalogue (`list-rules`) ─────────────────────────────────────────────

/// A single parameter of an alert rule variant.
struct RuleParam {
    name: &'static str,
    kind: &'static str,
    required: bool,
    bounds: Option<&'static str>,
}

/// Metadata describing one alert rule variant.
struct RuleMeta {
    variant: &'static str,
    summary: &'static str,
    params: &'static [RuleParam],
}

/// Authoritative catalogue of alert rule variants, sourced from the
/// `AlertRule` enum and validation bounds in `txwatch_config`.
fn rule_catalogue() -> Vec<RuleMeta> {
    vec![
        RuleMeta {
            variant: "AnyTransaction",
            summary: "Fires for every transaction involving the contract.",
            params: &[],
        },
        RuleMeta {
            variant: "TransactionFailed",
            summary: "Fires when a transaction fails (successful = false).",
            params: &[],
        },
        RuleMeta {
            variant: "InsufficientFunds",
            summary: "Fires on failures decoded as txINSUFFICIENT_BALANCE (result code -7).",
            params: &[],
        },
        RuleMeta {
            variant: "SorobanInvocation",
            summary: "Fires when a Soroban host function is invoked, regardless of name.",
            params: &[],
        },
        RuleMeta {
            variant: "LargeTransfer",
            summary: "Fires when the payment amount is at least the threshold.",
            params: &[
                RuleParam {
                    name: "threshold_xlm",
                    kind: "integer",
                    required: true,
                    bounds: Some("> 0; one of threshold_xlm/threshold_stroops; <= 1000000000 XLM"),
                },
                RuleParam {
                    name: "threshold_stroops",
                    kind: "integer",
                    required: false,
                    bounds: Some("> 0; 1 XLM = 10000000 stroops"),
                },
            ],
        },
        RuleMeta {
            variant: "FunctionCalled",
            summary: "Fires when exactly `function_name` is invoked (case-sensitive).",
            params: &[RuleParam {
                name: "function_name",
                kind: "string",
                required: true,
                bounds: Some("non-blank"),
            }],
        },
        RuleMeta {
            variant: "FunctionCallCount",
            summary: "Fires when `function_name` is invoked at least `min_count` times.",
            params: &[
                RuleParam {
                    name: "function_name",
                    kind: "string",
                    required: true,
                    bounds: Some("non-blank"),
                },
                RuleParam {
                    name: "min_count",
                    kind: "integer",
                    required: true,
                    bounds: Some("> 0"),
                },
            ],
        },
        RuleMeta {
            variant: "AdminFunctionCalled",
            summary: "Fires when any listed function is invoked (case-insensitive).",
            params: &[RuleParam {
                name: "function_names",
                kind: "string[]",
                required: true,
                bounds: Some("non-empty; entries non-blank"),
            }],
        },
        RuleMeta {
            variant: "HighFee",
            summary: "Fires when the fee charged is at least the threshold.",
            params: &[
                RuleParam {
                    name: "threshold_stroops",
                    kind: "integer",
                    required: true,
                    bounds: Some("> 0; one of threshold_stroops/threshold_xlm"),
                },
                RuleParam {
                    name: "threshold_xlm",
                    kind: "integer",
                    required: false,
                    bounds: Some("> 0; converted to stroops at validation time"),
                },
            ],
        },
        RuleMeta {
            variant: "SourceAccountMatch",
            summary: "Fires when the transaction source account equals the configured G-address.",
            params: &[RuleParam {
                name: "source_account",
                kind: "string",
                required: true,
                bounds: Some("56-char G... account ID"),
            }],
        },
        RuleMeta {
            variant: "MultiSigThreshold",
            summary: "Fires when the envelope carries more than `min_signers` signatures.",
            params: &[RuleParam {
                name: "min_signers",
                kind: "integer",
                required: true,
                bounds: Some("> 0"),
            }],
        },
        RuleMeta {
            variant: "TimeWindow",
            summary: "Restricts firing to UTC hours/weekdays; optionally wraps a parameterless rule.",
            params: &[
                RuleParam {
                    name: "hours_utc",
                    kind: "string",
                    required: true,
                    bounds: Some("HH:MM-HH:MM"),
                },
                RuleParam {
                    name: "weekdays",
                    kind: "string[]",
                    required: false,
                    bounds: Some("Mon..Sun; empty means every day"),
                },
                RuleParam {
                    name: "wrap_rule",
                    kind: "string",
                    required: false,
                    bounds: Some(
                        "AnyTransaction | TransactionFailed | InsufficientFunds | SorobanInvocation | LargeTransfer",
                    ),
                },
            ],
        },
        RuleMeta {
            variant: "LedgerSequenceRange",
            summary: "Fires when the transaction ledger sequence lies within [from, to].",
            params: &[
                RuleParam {
                    name: "from",
                    kind: "integer",
                    required: true,
                    bounds: Some(">= 0"),
                },
                RuleParam {
                    name: "to",
                    kind: "integer",
                    required: true,
                    bounds: Some(">= from"),
                },
            ],
        },
    ]
}

/// Builds the machine-readable `list-rules --output json` document.
fn list_rules_json() -> serde_json::Value {
    let rules: Vec<_> = rule_catalogue()
        .into_iter()
        .map(|r| {
            let params: Vec<_> = r
                .params
                .iter()
                .map(|p| {
                    serde_json::json!({
                        "name": p.name,
                        "type": p.kind,
                        "required": p.required,
                        "bounds": p.bounds,
                    })
                })
                .collect();
            serde_json::json!({
                "variant": r.variant,
                "summary": r.summary,
                "parameters": params,
            })
        })
        .collect();
    serde_json::json!({ "rules": rules })
}

/// Renders the human-readable `list-rules` table.
fn render_rules_table() -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "{:<22} {:<20} {:<10} {:<8} {}\n",
        "VARIANT", "PARAMETER", "TYPE", "REQUIRED", "BOUNDS"
    ));
    out.push_str(&format!("{}\n", "-".repeat(88)));
    for rule in rule_catalogue() {
        if rule.params.is_empty() {
            out.push_str(&format!("{:<22} {:<20}\n", rule.variant, "-"));
            continue;
        }
        for (i, p) in rule.params.iter().enumerate() {
            let variant = if i == 0 { rule.variant } else { "" };
            out.push_str(&format!(
                "{:<22} {:<20} {:<10} {:<8} {}\n",
                variant,
                p.name,
                p.kind,
                if p.required { "yes" } else { "no" },
                p.bounds.unwrap_or("-")
            ));
        }
    }
    out
}

/// Renders the markdown rule-type table used by `make docs`.
fn render_rules_markdown() -> String {
    let mut out = String::from("| Rule type | Parameters |\n|---|---|\n");
    for rule in rule_catalogue() {
        if rule.params.is_empty() {
            out.push_str(&format!("| `{}` | (none) |\n", rule.variant));
        } else {
            let params: Vec<String> = rule
                .params
                .iter()
                .map(|p| {
                    format!(
                        "`{}` ({})",
                        p.name,
                        if p.required { "required" } else { "optional" }
                    )
                })
                .collect();
            out.push_str(&format!("| `{}` | {} |\n", rule.variant, params.join(", ")));
        }
    }
    out
}

// ── Generated documentation snippets (`docs-snippets`) ───────────────────────

/// Static description of one payload field, mirroring `AlertPayload`.
struct PayloadField {
    name: &'static str,
    kind: &'static str,
    always_present: bool,
    note: &'static str,
}

/// The documented payload field list; kept in lock-step with the committed
/// contract fixture `tests/contracts/payload-v1.json`.
fn payload_fields() -> Vec<PayloadField> {
    vec![
        PayloadField {
            name: "label",
            kind: "string",
            always_present: true,
            note: "Contract label from config.",
        },
        PayloadField {
            name: "contract_id",
            kind: "string",
            always_present: true,
            note: "Watched contract address.",
        },
        PayloadField {
            name: "contract_type",
            kind: "string",
            always_present: true,
            note: "`soroban` or `classic`.",
        },
        PayloadField {
            name: "network",
            kind: "string",
            always_present: true,
            note: "`mainnet` / `testnet` / `futurenet`.",
        },
        PayloadField {
            name: "network_passphrase",
            kind: "string",
            always_present: true,
            note: "Canonical Stellar network passphrase.",
        },
        PayloadField {
            name: "rule_type",
            kind: "string",
            always_present: true,
            note: "Stable machine-readable rule name.",
        },
        PayloadField {
            name: "rule_triggered",
            kind: "string",
            always_present: true,
            note: "Human-readable rule description.",
        },
        PayloadField {
            name: "transaction_hash",
            kind: "string",
            always_present: true,
            note: "Horizon transaction hash.",
        },
        PayloadField {
            name: "function_name",
            kind: "string?",
            always_present: true,
            note: "First invoked function, when any.",
        },
        PayloadField {
            name: "function_names",
            kind: "string[]",
            always_present: true,
            note: "All invoked functions.",
        },
        PayloadField {
            name: "amount_xlm",
            kind: "integer?",
            always_present: true,
            note: "Transferred amount in whole XLM.",
        },
        PayloadField {
            name: "amount_stroops",
            kind: "integer?",
            always_present: true,
            note: "Transferred amount in stroops.",
        },
        PayloadField {
            name: "fee_charged_stroops",
            kind: "integer?",
            always_present: true,
            note: "Fee charged, in stroops.",
        },
        PayloadField {
            name: "operation_count",
            kind: "integer?",
            always_present: true,
            note: "Operations in the transaction.",
        },
        PayloadField {
            name: "memo_type",
            kind: "string?",
            always_present: true,
            note: "Memo type, when present.",
        },
        PayloadField {
            name: "memo",
            kind: "string?",
            always_present: true,
            note: "Memo value, when present.",
        },
        PayloadField {
            name: "timestamp",
            kind: "integer",
            always_present: true,
            note: "Creation time, unix seconds.",
        },
        PayloadField {
            name: "timestamp_iso",
            kind: "string",
            always_present: true,
            note: "Creation time, RFC 3339.",
        },
        PayloadField {
            name: "horizon_link",
            kind: "string",
            always_present: true,
            note: "Canonical Horizon transaction URL.",
        },
        PayloadField {
            name: "explorer_link",
            kind: "string",
            always_present: true,
            note: "Stellar Expert transaction URL.",
        },
        PayloadField {
            name: "ledger_sequence",
            kind: "integer?",
            always_present: true,
            note: "Ledger sequence, when known.",
        },
        PayloadField {
            name: "source_account",
            kind: "string?",
            always_present: true,
            note: "Transaction source account.",
        },
        PayloadField {
            name: "result_code",
            kind: "integer?",
            always_present: true,
            note: "#703: decoded Horizon result code (nullable).",
        },
        PayloadField {
            name: "envelope_xdr_ref",
            kind: "string",
            always_present: false,
            note: "#703: raw envelope XDR; only with `include_xdr_refs`.",
        },
        PayloadField {
            name: "result_xdr_ref",
            kind: "string",
            always_present: false,
            note: "#703: raw result XDR; only with `include_xdr_refs`.",
        },
        PayloadField {
            name: "tags",
            kind: "object?",
            always_present: false,
            note: "Contract tags, when configured.",
        },
    ]
}

/// Static description of one config default, mirroring `AppConfig`.
struct ConfigDefault {
    key: &'static str,
    default: &'static str,
    note: &'static str,
}

/// Documented configuration defaults table.
fn config_defaults() -> Vec<ConfigDefault> {
    vec![
        ConfigDefault {
            key: "poll_interval_seconds",
            default: "(required)",
            note: "Seconds between poll cycles; must be >= 5.",
        },
        ConfigDefault {
            key: "webhook_timeout_seconds",
            default: "15",
            note: "Per-request webhook delivery timeout.",
        },
        ConfigDefault {
            key: "http_pool_max_idle_per_host",
            default: "10",
            note: "Idle connections per host.",
        },
        ConfigDefault {
            key: "http_tcp_keepalive_secs",
            default: "30",
            note: "TCP keepalive; 0 disables.",
        },
        ConfigDefault {
            key: "max_alerts_per_cycle",
            default: "(none)",
            note: "Unlimited when unset.",
        },
        ConfigDefault {
            key: "include_xdr_refs",
            default: "false",
            note: "#703: append raw XDR reference fields to payloads.",
        },
        ConfigDefault {
            key: "horizon_startup_check",
            default: "false",
            note: "Warn-only Horizon startup probe.",
        },
        ConfigDefault {
            key: "contracts.enabled",
            default: "true",
            note: "Set false to pause a contract.",
        },
        ConfigDefault {
            key: "contracts.webhook_compress",
            default: "false",
            note: "Gzip webhook bodies.",
        },
        ConfigDefault {
            key: "contracts.webhook_rule_filter",
            default: "[]",
            note: "Empty list delivers all rule types.",
        },
        ConfigDefault {
            key: "contracts.include_xdr_refs",
            default: "false",
            note: "#703 per-contract XDR knob; enables the fields when true.",
        },
    ]
}

/// Renders the payload-fields markdown table.
fn render_payload_fields_markdown() -> String {
    let mut out = String::from("| Field | Type | Always present | Notes |\n|---|---|---|---|\n");
    for field in payload_fields() {
        out.push_str(&format!(
            "| `{}` | `{}` | {} | {} |\n",
            field.name,
            field.kind,
            if field.always_present {
                "yes"
            } else {
                "optional"
            },
            field.note
        ));
    }
    out
}

/// Renders the config-defaults markdown table.
fn render_config_defaults_markdown() -> String {
    let mut out = String::from("| Key | Default | Notes |\n|---|---|---|\n");
    for entry in config_defaults() {
        out.push_str(&format!(
            "| `{}` | `{}` | {} |\n",
            entry.key, entry.default, entry.note
        ));
    }
    out
}

/// Extracts rule variant names documented as `### \`Variant\`` headings in the
/// alert rules markdown file.
///
/// Only backticked PascalCase headings are treated as rule variants, so
/// neighbouring documentation sections (for example `### \`network_passphrase\``
/// or `### \`result_code\` …`) and lowercase SSE event headings do not register
/// as catalogue entries.
fn documented_rule_variants(markdown: &str) -> Vec<String> {
    markdown
        .lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("### ")?;
            let name = rest.trim().trim_matches('`').trim();
            let looks_like_variant = !name.is_empty()
                && name
                    .chars()
                    .enumerate()
                    .all(|(i, c)| c.is_ascii_alphanumeric() && (i != 0 || c.is_ascii_uppercase()));
            looks_like_variant.then(|| name.to_string())
        })
        .collect()
}

/// Diffs the rule catalogue against the documented rule sections, returning a
/// list of human-readable mismatch descriptions (empty when in sync).
fn diff_rules_against_docs(markdown: &str) -> Vec<String> {
    let mut mismatches = Vec::new();
    let catalogue: Vec<String> = rule_catalogue()
        .into_iter()
        .map(|r| r.variant.to_string())
        .collect();
    let documented = documented_rule_variants(markdown);

    for variant in &catalogue {
        if !documented.iter().any(|d| d == variant) {
            mismatches.push(format!(
                "rule variant '{variant}' is in the catalogue but missing from docs"
            ));
        }
    }
    for doc in &documented {
        if !catalogue.iter().any(|c| c == doc) {
            mismatches.push(format!(
                "rule variant '{doc}' is documented but missing from the catalogue"
            ));
        }
    }
    mismatches
}

// ── JSON import schema ────────────────────────────────────────────────────────

/// Top-level JSON import document.
#[derive(Debug, serde::Deserialize)]
struct ImportDocument {
    contracts: Vec<ImportContract>,
}

/// A single contract entry in the JSON import document.
#[derive(Debug, serde::Deserialize)]
struct ImportContract {
    contract_id: String,
    label: String,
    network: String,
    webhook_url: String,
    #[serde(default)]
    webhook_secret: Option<String>,
}

/// Validates a Stellar contract ID: a 56-character StrKey starting with `C`
/// and consisting only of base32 characters.
fn is_valid_contract_id(id: &str) -> bool {
    id.len() == 56
        && id.starts_with('C')
        && id
            .chars()
            .all(|c| c.is_ascii_uppercase() || ('2'..='7').contains(&c))
}

/// Validates the imported contracts and returns a list of human-readable errors.
fn validate_import(doc: &ImportDocument) -> Vec<String> {
    let mut errors = Vec::new();
    if doc.contracts.is_empty() {
        errors.push("import contains no contracts".to_string());
    }
    for (i, c) in doc.contracts.iter().enumerate() {
        if c.label.trim().is_empty() {
            errors.push(format!("contracts[{i}]: label must not be empty"));
        }
        if !is_valid_contract_id(&c.contract_id) {
            errors.push(format!(
                "contracts[{i}]: invalid contract_id '{}' (expected 56-char StrKey starting with 'C')",
                c.contract_id
            ));
        }
        if c.network.trim().is_empty() {
            errors.push(format!("contracts[{i}]: network must not be empty"));
        }
        if !(c.webhook_url.starts_with("http://") || c.webhook_url.starts_with("https://")) {
            errors.push(format!(
                "contracts[{i}]: webhook_url '{}' must start with http:// or https://",
                c.webhook_url
            ));
        }
    }
    errors
}

/// Renders validated import contracts into the TOML config format.
fn render_import_toml(doc: &ImportDocument) -> String {
    let mut out = String::new();
    out.push_str("poll_interval_seconds = 10\n\n");
    for c in &doc.contracts {
        out.push_str("[[contracts]]\n");
        out.push_str(&format!("contract_id = {:?}\n", c.contract_id));
        out.push_str(&format!("label = {:?}\n", c.label));
        out.push_str(&format!("network = {:?}\n", c.network));
        out.push_str(&format!("webhook_url = {:?}\n", c.webhook_url));
        if let Some(secret) = &c.webhook_secret {
            // Never write resolved secret material; emit the env placeholder (#699).
            out.push_str("webhook_secret = \"${TXWATCH_WEBHOOK_SECRET}\"\n");
            let _ = secret;
        }
        out.push_str("\n  [[contracts.rules]]\n  type = \"AnyTransaction\"\n\n");
    }
    out
}

// ── Validate summary formatter ────────────────────────────────────────────────

/// Renders the human-readable summary printed by the `validate` subcommand.
struct ValidateSummary<'a> {
    config: &'a AppConfig,
}

impl fmt::Display for ValidateSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cfg = self.config;
        writeln!(f, "Config is valid.")?;
        writeln!(f, "  poll_interval_seconds : {}", cfg.poll_interval_seconds)?;
        writeln!(f, "  contracts             : {}", cfg.contracts.len())?;
        writeln!(f)?;
        for c in &cfg.contracts {
            writeln!(
                f,
                "  [{network}] {label}",
                network = c.network.display_name(),
                label = c.label
            )?;
            writeln!(f, "    contract_id  : {}", c.contract_id)?;
            writeln!(f, "    webhook_url  : {}", c.webhook_url)?;
            writeln!(
                f,
                "    secret       : {}",
                if c.webhook_secret.is_some() {
                    "set"
                } else {
                    "none"
                }
            )?;
            let labels = rule_labels(c);
            writeln!(f, "    rules        : {}", labels.len())?;
            for label in &labels {
                writeln!(f, "      - {label}")?;
            }
            writeln!(f, "    horizon      : {}", c.network.horizon_base_url())?;
            writeln!(
                f,
                "    explorer     : {}/contract/{}",
                c.network.explorer_base_url(),
                c.contract_id
            )?;
            writeln!(f)?;
        }
        Ok(())
    }
}

// ── Entry point ───────────────────────────────────────────────────────────────

fn check_container_process() -> Result<()> {
    let stat = std::fs::read_to_string("/proc/1/stat")
        .context("cannot read /proc/1/stat; healthcheck must run inside a Linux container")?;
    let state = stat
        .rsplit_once(") ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .context("cannot parse state from /proc/1/stat")?;

    if matches!(state, "Z" | "X" | "x") {
        anyhow::bail!("container PID 1 is not running (state {state})");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Machine-readable stdout commands: never initialise tracing so their output
    // stays parseable (schema, list-rules, docs-snippets, config export).
    if !matches!(
        &cli.command,
        Command::Schema
            | Command::ListRules { .. }
            | Command::DocsSnippets { .. }
            | Command::ConfigExport { .. }
    ) {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
            .init();
    }

    match cli.command {
        Command::Schema => {
            // Schema generation must be feature-independent: always emit the
            // same AppConfig::json_schema() document regardless of which
            // optional features are compiled in, and keep stdout free of logs.
            let schema = AppConfig::json_schema();
            println!("{}", serde_json::to_string_pretty(&schema)?);
            Ok(())
        }

        Command::Validate {
            check_webhooks,
            check_contracts,
            output,
        } => {
            let cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            match output {
                OutputFormat::Text => print!("{}", ValidateSummary { config: &cfg }),
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&validate_json(&cfg))?)
                }
                OutputFormat::Markdown => print!("{}", ValidateSummary { config: &cfg }),
            }

            if check_webhooks {
                let client = Client::builder()
                    .timeout(Duration::from_secs(15))
                    .build()
                    .context("failed to build HTTP client")?;

                for c in &cfg.contracts {
                    match check_webhook_reachable(&client, &c.webhook_url).await {
                        Err(e) => {
                            warn!(webhook_url = %c.webhook_url, contract = %c.label, error = %e, "webhook reachability check failed");
                        }
                        Ok(false) => {
                            warn!(webhook_url = %c.webhook_url, contract = %c.label, "webhook endpoint is unreachable");
                        }
                        Ok(true) => {
                            info!(webhook_url = %c.webhook_url, contract = %c.label, "webhook reachable");
                        }
                    }
                }
            }

            if check_contracts {
                let client = Client::builder()
                    .timeout(Duration::from_secs(15))
                    .build()
                    .context("failed to build HTTP client")?;

                for c in &cfg.contracts {
                    let horizon = c
                        .horizon_url
                        .as_deref()
                        .unwrap_or_else(|| c.network.horizon_base_url());
                    match check_contract_exists(&client, horizon, &c.contract_id).await {
                        Ok(true) => {
                            info!(contract = %c.label, network = %c.network, "contract found on network");
                        }
                        Ok(false) => {
                            warn!(
                                contract = %c.label,
                                contract_id = %c.contract_id,
                                network = %c.network,
                                "contract not found on network; check contract_id / network"
                            );
                        }
                        Err(e) => {
                            warn!(contract = %c.label, network = %c.network, error = %e, "contract existence check failed");
                        }
                    }
                }
            }
            Ok(())
        }

        Command::TestWebhook {
            url,
            label,
            secret,
            timeout,
        } => {
            let cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            let first_contract = cfg.contracts.first().ok_or_else(|| {
                anyhow::anyhow!("config has no contracts; cannot derive network for test-webhook")
            })?;
            let payload = test_payload_with_network(
                &label,
                &url,
                &first_contract.network,
                first_contract.network.horizon_base_url(),
            );

            // Prefer the explicit --secret flag, otherwise fall back to the
            // webhook_secret configured for the first contract.
            let secret = secret.or_else(|| {
                first_contract
                    .webhook_secret
                    .as_ref()
                    .map(|s| s.expose_secret().to_owned())
            });

            let client = Client::builder()
                .timeout(Duration::from_secs(timeout))
                .build()
                .context("failed to build HTTP client")?;

            info!(url = %url, timeout_secs = timeout, "sending test webhook");
            send_webhook_once(&client, &url, &payload, secret.as_deref())
                .await
                .with_context(|| format!("test webhook to '{}' failed", url))?;

            match secret.as_deref() {
                Some(s) => {
                    let body = serde_json::to_vec(&payload)?;
                    let signature = txwatch_notifier::sign_payload(s, &body);
                    println!("X-TxWatch-Signature: {}", signature);
                    println!(
                        "Test webhook delivered successfully to {} (signed with HMAC-SHA256)",
                        url
                    );
                }
                None => {
                    println!("Test webhook delivered successfully to {} (unsigned)", url);
                }
            }
            Ok(())
        }

        Command::ListRules {
            output,
            check_docs,
            docs,
        } => {
            match output {
                OutputFormat::Text => print!("{}", render_rules_table()),
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&list_rules_json())?)
                }
                OutputFormat::Markdown => print!("{}", render_rules_markdown()),
            }

            if check_docs {
                let markdown = std::fs::read_to_string(&docs).with_context(|| {
                    format!("failed to read alert rules docs '{}'", docs.display())
                })?;
                let mismatches = diff_rules_against_docs(&markdown);
                if !mismatches.is_empty() {
                    for m in &mismatches {
                        eprintln!("error: {}", m);
                    }
                    return Err(anyhow::anyhow!(
                        "rule catalogue is out of sync with {} ({} mismatch(es))",
                        docs.display(),
                        mismatches.len()
                    ));
                }
                info!(docs = %docs.display(), "rule catalogue matches documentation");
            }
            Ok(())
        }

        Command::DocsSnippets { section } => {
            match section {
                DocsSection::PayloadFields => print!("{}", render_payload_fields_markdown()),
                DocsSection::ConfigDefaults => print!("{}", render_config_defaults_markdown()),
            }
            Ok(())
        }

        Command::ConfigExport {
            output: output_path,
            json,
        } => {
            let cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            let content = if json {
                cfg.export_json()
                    .context("failed to export config as JSON")?
            } else {
                cfg.export_toml()
                    .context("failed to export config as TOML")?
            };
            match output_path {
                Some(path) => {
                    std::fs::write(&path, &content).with_context(|| {
                        format!("failed to write export to '{}'", path.display())
                    })?;
                    eprintln!("config exported to {}", path.display());
                }
                None => print!("{}", content),
            }
            Ok(())
        }

        Command::Import { from, output } => {
            let raw = std::fs::read_to_string(&from)
                .with_context(|| format!("failed to read import file '{}'", from.display()))?;
            let doc: ImportDocument = serde_json::from_str(&raw).with_context(|| {
                format!("failed to parse JSON import file '{}'", from.display())
            })?;

            let errors = validate_import(&doc);
            if !errors.is_empty() {
                for e in &errors {
                    eprintln!("error: {}", e);
                }
                return Err(anyhow::anyhow!(
                    "import validation failed with {} error(s)",
                    errors.len()
                ));
            }

            let toml = render_import_toml(&doc);
            std::fs::write(&output, toml)
                .with_context(|| format!("failed to write output file '{}'", output.display()))?;
            println!(
                "Imported {} contract(s) from {} to {}",
                doc.contracts.len(),
                from.display(),
                output.display()
            );
            Ok(())
        }

        Command::Healthcheck => check_container_process(),

        Command::Watch {
            dry_run,
            from_beginning,
            poll_once,
            stream_addr,
            stream_token,
            contracts,
        } => {
            let mut cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;

            if let Some(labels) = &contracts {
                cfg.contracts
                    .retain(|c| labels.iter().any(|l| l == &c.label));
            }

            if poll_once {
                let failed = txwatch_poller::run_once(cfg, dry_run).await?;
                if failed > 0 {
                    anyhow::bail!("{failed} contract poll(s) failed");
                }
                info!("poll-once: single cycle complete with no contract failures");
                return Ok(());
            }

            run_watch(
                cli.config,
                cfg,
                dry_run,
                from_beginning,
                stream_addr,
                stream_token,
            )
            .await
        }
    }
}

/// Sends a HEAD request to `url` and reports whether the endpoint responded.
/// Any HTTP response (including 405 Method Not Allowed) counts as reachable;
/// only 5xx responses and transport errors are treated as unreachable.
async fn check_webhook_reachable(client: &Client, url: &str) -> Result<bool> {
    let resp = client.head(url).send().await?;
    Ok(!resp.status().is_server_error())
}

/// Queries `GET {horizon}/accounts/{contract_id}`. Returns `Ok(false)` on 404
/// (contract not present on that network) and `Ok(true)` on any success status.
async fn check_contract_exists(client: &Client, horizon: &str, contract_id: &str) -> Result<bool> {
    let horizon = horizon.trim_end_matches('/');
    let url = format!("{horizon}/accounts/{contract_id}");
    let resp = client.get(&url).send().await?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    if !resp.status().is_success() {
        anyhow::bail!("Horizon returned HTTP {} for {}", resp.status(), url);
    }
    Ok(true)
}

/// Runs the continuous watch loop (default behavior).
async fn run_watch(
    config_path: PathBuf,
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    stream_addr: Option<std::net::SocketAddr>,
    stream_token: Option<String>,
) -> Result<()> {
    // The hot-reload watcher keeps its own copy (AppConfig is not Clone).
    let shared = Arc::new(RwLock::new(AppConfig::from_file(&config_path)?));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    spawn_config_watcher(config_path, Arc::clone(&shared), shutdown_rx.clone());

    // Keep the sender alive for the lifetime of the watch loop.
    let (_alert_tx, alert_rx) = tokio::sync::broadcast::channel::<String>(256);
    if let Some(addr) = stream_addr {
        stream::run_sse_server(addr, stream_token, alert_rx).await?;
    }

    let poller = tokio::spawn(txwatch_poller::run_with_options(
        cfg,
        dry_run,
        from_beginning,
        shutdown_rx,
    ));

    tokio::signal::ctrl_c().await.ok();
    info!("shutdown signal received");
    let _ = shutdown_tx.send(true);
    poller.await.context("poller task panicked")?
}
