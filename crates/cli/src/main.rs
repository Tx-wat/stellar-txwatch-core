use std::{fmt, path::{Path, PathBuf}, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use reqwest::{Client, StatusCode};
use tokio::sync::{watch, RwLock};
use tracing::{info, warn};
use txwatch_config::{AppConfig, TomlSourceSpan, WatchedContract};
use serde::Deserialize;
use txwatch_notifier::{
    build_client, build_client_with_settings, send_webhook_once_compressed,
    test_payload_with_network, HttpClientSettings,
};

mod stream;

/// Debounce window for config file change events.
const CONFIG_WATCH_DEBOUNCE: Duration = Duration::from_millis(250);

/// Resolves the directory containing `contracts_dir` fragments, if configured.
/// Relative paths are resolved against the directory of the main config file.
fn resolve_contracts_dir(config_path: &std::path::Path, cfg: &AppConfig) -> Option<PathBuf> {
    let dir = cfg.contracts_dir.as_ref()?;
    let dir = std::path::Path::new(dir);
    if dir.is_absolute() {
        Some(dir.to_path_buf())
    } else {
        let base = config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        Some(base.join(dir))
    }
}

/// Spawns a background task that watches `path` (and the configured
/// `contracts_dir`, recursively) for modifications and reloads the config into
/// `shared` on each debounced change. Parse/validation failures are logged and
/// the previous config is retained. The task exits when `shutdown_rx` observes
/// `true`.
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
                if matches!(
                    event.kind,
                    EventKind::Modify(_) | EventKind::Create(_) | EventKind::Remove(_)
                ) {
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

        // Also watch the configured contracts fragment directory recursively so
        // edits to any fragment coalesce into a single debounced reload.
        let contracts_dir = {
            let guard = shared.read().await;
            resolve_contracts_dir(&path, &guard)
        };
        if let Some(dir) = &contracts_dir {
            if dir.exists() {
                if let Err(e) = watcher.watch(dir, RecursiveMode::Recursive) {
                    warn!(error = %e, path = %dir.display(), "failed to watch contracts directory; fragment hot-reload disabled");
                } else {
                    info!(path = %dir.display(), "contracts directory watcher started");
                }
            } else {
                warn!(path = %dir.display(), "contracts directory does not exist; fragment hot-reload disabled");
            }
        }

        info!(path = %path.display(), "config file watcher started");
=======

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

                    match load_config(&path) {
                        Ok(new_cfg) => {
                            if let Err(e) = validate_webhook_dns(&new_cfg).await {
                                #[cfg(feature = "metrics")]
                                txwatch_poller::metrics::inc_config_reload_errors();
                                warn!(error = %e, path = %path.display(), "config reload failed; keeping previous config");
                                continue;
                            }
                            let mut guard = shared.write().await;
                            // Issue #687: snapshot a (contract_id -> rules fingerprint) map
                            // from the config being replaced, then diff it against the
                            // incoming one so operators can see exactly what a hot-reload
                            // changed without having to diff the TOML themselves.
                            let old_fingerprint = config_fingerprint(&guard);
                            let new_fingerprint = config_fingerprint(&new_cfg);
                            *guard = new_cfg;
                            log_config_diff(&old_fingerprint, &new_fingerprint);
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

/// Per-contract fingerprint used to diff config reloads (Issue #687):
/// `contract_id -> (label, serialized rules)`. The rules are serialized to
/// JSON so a change in the effective rule set is detected without requiring
/// `AlertRule`/`RuleEntry` to implement `PartialEq`.
fn config_fingerprint(cfg: &AppConfig) -> std::collections::HashMap<String, (String, String)> {
    cfg.contracts
        .iter()
        .map(|c| {
            let rules_json = serde_json::to_string(&c.rules).unwrap_or_default();
            (c.contract_id.clone(), (c.label.clone(), rules_json))
        })
        .collect()
}

/// Logs the difference between two config fingerprints produced by
/// [`config_fingerprint`]: contracts added, contracts removed, and contracts
/// whose rule set changed (Issue #687). A no-op reload (identical fingerprints)
/// logs nothing beyond the usual "config reloaded" line.
fn log_config_diff(
    old: &std::collections::HashMap<String, (String, String)>,
    new: &std::collections::HashMap<String, (String, String)>,
) {
    let mut added: Vec<&str> = new
        .keys()
        .filter(|id| !old.contains_key(id.as_str()))
        .map(|s| s.as_str())
        .collect();
    added.sort();

    let mut removed: Vec<&str> = old
        .keys()
        .filter(|id| !new.contains_key(id.as_str()))
        .map(|s| s.as_str())
        .collect();
    removed.sort();

    let mut changed_rules: Vec<String> = old
        .iter()
        .filter_map(|(id, (_, old_rules))| {
            new.get(id).and_then(|(label, new_rules)| {
                if new_rules != old_rules {
                    Some(format!("{} ({})", label, id))
                } else {
                    None
                }
            })
        })
        .collect();
    changed_rules.sort();

    if !added.is_empty() {
        info!(contracts = ?added, "config reload: contracts added");
    }
    if !removed.is_empty() {
        info!(contracts = ?removed, "config reload: contracts removed");
    }
    if !changed_rules.is_empty() {
        info!(contracts = ?changed_rules, "config reload: rule sets changed");
    }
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
    /// Path to the TOML config file [env: TXWATCH_CONFIG]
    #[arg(short, long, env = "TXWATCH_CONFIG", default_value = "config/example.toml")]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print JSON Schema for AppConfig (no config file is required)
    Schema,

    /// Print the rule catalogue (rule type, label, required fields, description) as JSON
    ListRules,

    /// Print generated documentation snippets (rule table, payload fields, config defaults)
    /// as JSON. Used by `make docs` to keep README and docs/alert-rules.md in sync.
    DocsSnippets,

    /// Start the polling engine (watches all contracts in the config)
    Watch {
        /// Do not actually send webhooks; only log matched rules.
        /// Dry-run guarantee: Horizon reads are allowed, but all outbound
        /// webhook sends (including batched, signed, and compressed payloads)
        /// are prohibited.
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

        /// Address to bind the combined operational endpoints (/metrics, /stream)
        /// on a single listener (e.g. 127.0.0.1:9090). Preferred over the
        /// deprecated --stream-addr / metrics listener flags.
        #[arg(long)]
        ops_addr: Option<std::net::SocketAddr>,

        /// Deprecated: use --ops-addr instead. Optional address to bind the
        /// SSE /stream alert server (e.g. 127.0.0.1:8088)
        #[arg(long, conflicts_with = "ops_addr")]
        stream_addr: Option<std::net::SocketAddr>,

        /// Optional bearer token for SSE /stream endpoint authentication
        #[arg(long, env = "TXWATCH_STREAM_TOKEN")]
        stream_token: Option<String>,

        /// Optional HMAC-SHA256 secret that signs every SSE event envelope
        /// (`signature` + `signed_fields` fields) using the same scheme as
        /// webhook signatures. Unset keeps the stream unsigned (Issue #728).
        #[arg(long, env = "TXWATCH_STREAM_SIGNING_SECRET")]
        stream_signing_secret: Option<String>,

        /// Only watch contracts whose label matches one of these (comma-separated)
        #[arg(long, value_delimiter = ',')]
        contracts: Option<Vec<String>>,

        /// Before polling, look up each contract_id on Horizon and warn (without
        /// failing) when it is not found on the configured network.
        #[arg(long)]
        check_contracts: bool,

        /// Output format for the `--poll-once --dry-run` report: `text` (default) or `json`.
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        report: OutputFormat,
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

    /// Check PID 1 and optionally verify enabled local HTTP endpoints
    Healthcheck {
        /// Local address of the expected Prometheus /metrics endpoint
        #[arg(long, env = "TXWATCH_HEALTHCHECK_METRICS_ADDR")]
        metrics_addr: Option<std::net::SocketAddr>,

        /// Local address of the expected SSE /stream endpoint
        #[arg(long, env = "TXWATCH_HEALTHCHECK_STREAM_ADDR")]
        stream_addr: Option<std::net::SocketAddr>,
    },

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

        /// Poll-cycle correlation id to send as X-TxWatch-Cycle-Id.
        /// Defaults to a freshly generated id when omitted.
        #[arg(long)]
        cycle_id: Option<String>,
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

    /// Replay permanently failed webhook deliveries from the dead-letter file
    ///
    /// Exit codes: 0 = all entries replayed (or dry-run listed), 1 = one or more replays failed
    ReplayDeadLetter {
        /// Override the destination URL for every replayed entry
        #[arg(long)]
        url_override: Option<String>,

        /// List queued entries without making any network calls
        #[arg(long)]
        dry_run: bool,
    },

    /// Enumerate every alert rule variant with its parameters and validation bounds
    ///
    /// Exit codes: 0 = success, 1 = docs cross-check mismatch
    ListRules {
        /// Output format: human-readable `text` table (default) or `json`.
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

    /// Inspect and manage persisted contract cursors without editing JSON
    ///
    /// Exit codes: 0 = success, 1 = error (file not found, invalid contract, etc.)
    Cursor {
        #[command(subcommand)]
        subcommand: CursorCommand,
    },
}

#[derive(Subcommand)]
enum CursorCommand {
    /// List all persisted cursors from the cursor file, showing contract labels/IDs and tokens
    List,

    /// Reset one or all contract cursors to a specific value
    Reset {
        /// Contract to reset, specified by label or contract_id
        #[arg(long)]
        contract: Option<String>,

        /// Reset to this value: 'now' (latest transaction), '0' (earliest), or a specific Horizon paging token
        #[arg(long, default_value = "now")]
        to: String,

        /// Also show the cursors after reset
        #[arg(long)]
        show_after: bool,
    },
}

/// Output format for the `validate` subcommand.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum OutputFormat {
    Text,
    Json,
}

/// Builds the machine-readable `--poll-once --dry-run --report json` document.
fn dry_run_report_json(report: &txwatch_poller::DryRunReport) -> serde_json::Value {
    let contracts: Vec<_> = report
        .contracts
        .iter()
        .map(|c| {
            let rules: Vec<_> = c
                .rules
                .iter()
                .map(|r| {
                    serde_json::json!({
                        "rule": r.rule,
                        "matches": r.matches,
                    })
                })
                .collect();
            serde_json::json!({
                "label": c.label,
                "contract_id": c.contract_id,
                "transactions": c.transactions,
                "rules": rules,
            })
        })
        .collect();
    serde_json::json!({
        "dry_run": true,
        "failed_contracts": report.failed_contracts,
        "contracts": contracts,
    })
}

/// Renders the human-readable `--poll-once --dry-run` report table.
fn render_dry_run_report(report: &txwatch_poller::DryRunReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "{:<24} {:<24} {:<12} {:<24} {}\n",
        "CONTRACT", "CONTRACT_ID", "TRANSACTIONS", "RULE", "MATCHES"
    ));
    out.push_str(&format!("{}\n", "-".repeat(100)));
    for c in &report.contracts {
        if c.rules.is_empty() {
            out.push_str(&format!(
                "{:<24} {:<24} {:<12} {:<24} {}\n",
                c.label, c.contract_id, c.transactions, "-", "-"
            ));
            continue;
        }
        for (i, r) in c.rules.iter().enumerate() {
            let label = if i == 0 { c.label.as_str() } else { "" };
            let contract_id = if i == 0 { c.contract_id.as_str() } else { "" };
            let txs = if i == 0 {
                c.transactions.to_string()
            } else {
                String::new()
            };
            out.push_str(&format!(
                "{:<24} {:<24} {:<12} {:<24} {}\n",
                label, contract_id, txs, r.rule, r.matches
            ));
        }
    }
    out.push_str(&format!(
        "\nfailed_contracts: {}\n",
        report.failed_contracts
    ));
    out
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
                "rules": c.rules,
            })
        })
        .collect();
    
    let env_interpolations: Vec<_> = cfg
        .collect_env_references()
        .iter()
        .map(|(contract_label, field, var_name)| {
            let status = match AppConfig::resolve_env_reference(var_name) {
                Ok(()) => "resolved",
                Err(_) => "unresolved",
            };
            serde_json::json!({
                "contract": contract_label,
                "field": field,
                "variable": var_name,
                "status": status,
            })
        })
        .collect();
    
    serde_json::json!({
        "valid": true,
        "poll_interval_seconds": cfg.poll_interval_seconds,
        "contracts": contracts,
        "rule_lint_findings": cfg.rule_lint_findings(),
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
    payload_fields: &'static [&'static str],
}

/// Authoritative catalogue of alert rule variants, sourced from the
/// `AlertRule` enum and the validation constants in `txwatch_config`.
fn rule_catalogue() -> Vec<RuleMeta> {
    vec![
        RuleMeta {
            variant: "Transfer",
            summary: "Fires on token transfer events matching the configured asset.",
            params: &[
                RuleParam {
                    name: "asset",
                    kind: "string",
                    required: true,
                    bounds: None,
                },
                RuleParam {
                    name: "min_amount",
                    kind: "integer",
                    required: false,
                    bounds: Some(">= 0"),
                },
            ],
            payload_fields: &["rule", "contract_id", "asset", "amount", "from", "to"],
        },
        RuleMeta {
            variant: "ContractCall",
            summary: "Fires when a contract function is invoked.",
            params: &[
                RuleParam {
                    name: "function",
                    kind: "string",
                    required: true,
                    bounds: None,
                },
            ],
            payload_fields: &["rule", "contract_id", "function", "args"],
        },
        RuleMeta {
            variant: "Threshold",
            summary: "Fires when an observed numeric value crosses a threshold.",
            params: &[
                RuleParam {
                    name: "metric",
                    kind: "string",
                    required: true,
                    bounds: None,
                },
                RuleParam {
                    name: "threshold",
                    kind: "number",
                    required: true,
                    bounds: None,
                },
            ],
            payload_fields: &["rule", "contract_id", "metric", "value", "threshold"],
        },
        RuleMeta {
            variant: "BalanceChange",
            summary: "Fires when an account balance changes by more than a bound.",
            params: &[
                RuleParam {
                    name: "account",
                    kind: "string",
                    required: true,
                    bounds: None,
                },
                RuleParam {
                    name: "delta",
                    kind: "integer",
                    required: true,
                    bounds: None,
                },
            ],
            payload_fields: &["rule", "contract_id", "account", "delta"],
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
                "payload_fields": r.payload_fields,
            })
        })
        .collect();
    serde_json::json!({ "rules": rules })
}

/// Renders the human-readable `list-rules` table.
fn render_rules_table() -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "{:<16} {:<24} {:<10} {:<8} {}\n",
        "VARIANT", "PARAMETER", "TYPE", "REQUIRED", "BOUNDS"
    ));
    out.push_str(&format!("{}\n", "-".repeat(78)));
    for rule in rule_catalogue() {
        if rule.params.is_empty() {
            out.push_str(&format!("{:<16} {:<24}\n", rule.variant, "-"));
            continue;
        }
        for (i, p) in rule.params.iter().enumerate() {
            let variant = if i == 0 { rule.variant } else { "" };
            out.push_str(&format!(
                "{:<16} {:<24} {:<10} {:<8} {}\n",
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

/// Extracts rule variant names documented as `### <Variant>` headings in the
/// alert rules markdown file.
fn documented_rule_variants(markdown: &str) -> Vec<String> {
    markdown
        .lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("### ")?;
            let name = rest.trim().trim_end_matches(':').trim();
            if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            }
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
                "rule variant '{}' is in the catalogue but missing from docs",
                variant
            ));
        }
    }
    for doc in &documented {
        if !catalogue.iter().any(|c| c == doc) {
            mismatches.push(format!(
                "rule variant '{}' is documented but missing from the catalogue",
                doc
            ));
        }
    }
    mismatches
}

// ── JSON import schema ────────────────────────────────────────────────────────

/// Top-level JSON import document.
#[derive(Debug, Deserialize)]
struct ImportDocument {
    contracts: Vec<ImportContract>,
}

/// A single contract entry in the JSON import document.
#[derive(Debug, Deserialize)]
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
    for c in &doc.contracts {
        out.push_str("[[contracts]]\n");
        out.push_str(&format!("contract_id = {:?}\n", c.contract_id));
        out.push_str(&format!("label = {:?}\n", c.label));
        out.push_str(&format!("network = {:?}\n", c.network));
        out.push_str(&format!("webhook_url = {:?}\n", c.webhook_url));
        if let Some(secret) = &c.webhook_secret {
            out.push_str(&format!("webhook_secret = {:?}\n", secret));
        }
        out.push('\n');
    }
    out
}

/// Output format for the `validate` subcommand.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    /// Human-readable summary (default).
    Text,
    /// Machine-readable JSON, for CI pipelines.
    Json,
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
            writeln!(f, "    rules        : {}", c.rules.len())?;
            for rule in &c.rules {
                writeln!(f, "      - {}", rule.label())?;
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
        let lint_findings = cfg.rule_lint_findings();
        if !lint_findings.is_empty() {
            writeln!(f, "  Rule-set lint warnings:")?;
            for finding in &lint_findings {
                writeln!(f, "    - {}", finding)?;
            }
            writeln!(f)?;
        }
        Ok(())
    }
}

// ── Startup banner ────────────────────────────────────────────────────────────

/// Renders the human-readable startup banner printed when the watch engine starts.
struct StartupBanner<'a> {
    config: &'a AppConfig,
}

impl fmt::Display for StartupBanner<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cfg = self.config;
        let mut networks: Vec<String> = cfg
            .contracts
            .iter()
            .map(|c| c.network.display_name().to_string())
            .collect();
        networks.sort();
        networks.dedup();
        let networks = if networks.is_empty() {
            "none".to_string()
        } else {
            networks.join(", ")
        };

        writeln!(f, "╔══════════════════════════════════════════════════════════╗")?;
        writeln!(f, "║  txwatch — Stellar Soroban contract monitor              ║")?;
        writeln!(f, "╚══════════════════════════════════════════════════════════╝")?;
        writeln!(f, "  version        : {}", VERSION)?;
        writeln!(f, "  contracts      : {}", cfg.contracts.len())?;
        writeln!(f, "  networks       : {}", networks)?;
        writeln!(f, "  poll_interval  : {}s", cfg.poll_interval_seconds)?;
        Ok(())
    }
}

// ── Validate JSON output ──────────────────────────────────────────────────────

/// Results of the optional `validate` network checks for one contract.
/// `None` means the check was not requested.
#[derive(Default, Clone, Copy)]
struct ContractChecks {
    webhook_reachable: Option<bool>,
    contract_found: Option<bool>,
}

/// Builds the JSON document printed by `validate --output json` (Issue #530).
///
/// The webhook secret is never included — only whether one is set.
fn validate_json(cfg: &AppConfig, checks: &[ContractChecks]) -> serde_json::Value {
    let contracts: Vec<serde_json::Value> = cfg
        .contracts
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut entry = serde_json::json!({
                "label": c.label,
                "contract_id": c.contract_id,
                "network": c.network.as_str(),
                "webhook_url": c.webhook_url,
                "secret": if c.webhook_secret.is_some() { "set" } else { "none" },
                "rules": c.rules.iter().map(|r| r.label()).collect::<Vec<_>>(),
                "horizon": c.horizon_base_url(),
            });
            let check = checks.get(i).copied().unwrap_or_default();
            if let Some(reachable) = check.webhook_reachable {
                entry["webhook_reachable"] = serde_json::Value::Bool(reachable);
            }
            if let Some(found) = check.contract_found {
                entry["contract_found"] = serde_json::Value::Bool(found);
            }
            entry
        })
        .collect();

    serde_json::json!({
        "valid": true,
        "poll_interval_seconds": cfg.poll_interval_seconds,
        "contracts": contracts,
    })
}

// ── Webhook reachability helper ───────────────────────────────────────────────

/// Returns `Ok(true)` if the endpoint responded with a non-error status,
/// `Ok(false)` if it responded with an error status, and `Err` on transport failure.
async fn check_webhook_reachable(client: &Client, url: &str) -> Result<bool> {
    let resp = client
        .head(url)
        .send()
        .await
        .with_context(|| format!("HEAD request to '{}' failed", url))?;
    Ok(!resp.status().is_client_error() && !resp.status().is_server_error()
        && resp.status() != StatusCode::NOT_FOUND)
}

/// Runs the webhook reachability check for every contract, logging a warning
/// for each unreachable endpoint. Returns one result per contract.
async fn check_all_webhooks(client: &Client, contracts: &[WatchedContract]) -> Vec<bool> {
    let mut results = Vec::with_capacity(contracts.len());
    for c in contracts {
        let ok = match check_webhook_reachable(client, &c.webhook_url).await {
            Err(e) => {
                warn!(webhook_url = %c.webhook_url, contract = %c.label, error = %e, "webhook reachability check failed");
                false
            }
            Ok(false) => {
                warn!(webhook_url = %c.webhook_url, contract = %c.label, "webhook endpoint is unreachable");
                false
            }
            Ok(true) => true,
        };
        results.push(ok);
    }
    results
}

// ── Contract existence check (Issue #525) ─────────────────────────────────────

/// Looks up `contract_id` via `GET {horizon_base}/accounts/{contract_id}`.
///
/// Returns `Ok(true)` when Horizon knows the address, `Ok(false)` on 404, and
/// `Err` on transport failures or any other unexpected status.
async fn check_contract_exists(client: &Client, horizon_base: &str, contract_id: &str) -> Result<bool> {
    let url = format!("{}/accounts/{}", horizon_base.trim_end_matches('/'), contract_id);
    let resp = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {} failed", url))?;
    match resp.status() {
        s if s.is_success() => Ok(true),
        StatusCode::NOT_FOUND => Ok(false),
        s => anyhow::bail!("Horizon returned HTTP {} for {}", s, url),
    }
}

/// Checks every contract against its network's Horizon. Never fails: a missing
/// contract or an unreachable Horizon only produces a warning, since the
/// contract may simply not have been deployed yet.
///
/// Returns one entry per contract: `Some(found)` when Horizon answered, or
/// `None` when the lookup itself failed.
async fn check_all_contracts(client: &Client, contracts: &[WatchedContract]) -> Vec<Option<bool>> {
    let mut results = Vec::with_capacity(contracts.len());
    for c in contracts {
        let horizon = c.horizon_base_url();
        let result = match check_contract_exists(client, horizon, &c.contract_id).await {
            Ok(true) => Some(true),
            Ok(false) => {
                warn!(
                    contract = %c.label,
                    contract_id = %c.contract_id,
                    network = %c.network.as_str(),
                    horizon = %horizon,
                    "contract_id not found on the configured network — check the network setting or deployment"
                );
                Some(false)
            }
            Err(e) => {
                warn!(contract = %c.label, contract_id = %c.contract_id, error = %e, "contract existence check failed");
                None
            }
        };
        results.push(result);
    }
    results
}

fn check_http_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .context("failed to build HTTP client")
}

// ── Tracing ───────────────────────────────────────────────────────────────────

/// Installs the log subscriber. Logs go to stderr so that stdout carries only
/// command output (e.g. `validate --output json` stays machine-parseable).
fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use txwatch_config::Network;

    fn contract(label: &str, contract_id: &str, network: Network, webhook_url: &str) -> WatchedContract {
        WatchedContract {
            label: label.to_string(),
            contract_id: contract_id.to_string(),
            network,
            rules: vec![],
            webhook_url: webhook_url.to_string(),
            webhook_secret: None,
            test_horizon_base_url: None,
            horizon_url: None,
            max_alerts_per_cycle: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            tags: None,
            tls: None,
            webhook_tls_cert_pem: None,
            webhook_compress: false,
        }
    }

    fn fixed_config() -> AppConfig {
        // Deserialise (without validation) so every optional field takes its default.
        let mut cfg: AppConfig =
            serde_json::from_value(serde_json::json!({ "poll_interval_seconds": 30, "contracts": [] }))
                .expect("minimal AppConfig should deserialise");
        cfg.contracts = vec![
            contract(
                "alpha",
                "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM",
                Network::Testnet,
                "https://example.com/hook-a",
            ),
            contract(
                "beta",
                "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBSC4",
                Network::Mainnet,
                "https://example.com/hook-b",
            ),
            contract(
                "gamma",
                "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC",
                Network::Testnet,
                "https://example.com/hook-c",
            ),
        ];
        cfg
    }

    #[test]
    fn startup_banner_snapshot() {
        let cfg = fixed_config();
        let rendered = StartupBanner { config: &cfg }.to_string();
        let expected = format!(
            "╔══════════════════════════════════════════════════════════╗\n\
             ║  txwatch — Stellar Soroban contract monitor              ║\n\
             ╚══════════════════════════════════════════════════════════╝\n\
             \x20 version        : {}\n\
             \x20 contracts      : 3\n\
             \x20 networks       : Stellar Mainnet, Stellar Testnet\n\
             \x20 poll_interval  : 30s\n",
            VERSION
        );
        assert_eq!(rendered, expected);
    }

    #[test]
    fn validate_json_lists_contracts_with_label_rules_and_webhook_url() {
        let mut cfg = fixed_config();
        cfg.contracts[0].rules = vec![txwatch_config::AlertRule::AnyTransaction];
        cfg.contracts[1].webhook_secret = Some("super-secret".into());

        let json = validate_json(&cfg, &[]);
        let contracts = json["contracts"].as_array().expect("contracts array");
        assert_eq!(json["valid"], true);
        assert_eq!(json["poll_interval_seconds"], 30);
        assert_eq!(contracts.len(), 3);
        assert_eq!(contracts[0]["label"], "alpha");
        assert_eq!(contracts[0]["webhook_url"], "https://example.com/hook-a");
        assert_eq!(contracts[0]["rules"], serde_json::json!(["AnyTransaction"]));
        assert_eq!(contracts[1]["secret"], "set");
        assert!(contracts[0].get("contract_found").is_none());
        assert!(
            !json.to_string().contains("super-secret"),
            "secret must never appear in JSON output"
        );
    }

    #[test]
    fn validate_json_includes_check_results_when_run() {
        let cfg = fixed_config();
        let checks = vec![
            ContractChecks { webhook_reachable: Some(true), contract_found: Some(false) },
            ContractChecks::default(),
            ContractChecks::default(),
        ];
        let json = validate_json(&cfg, &checks);
        assert_eq!(json["contracts"][0]["webhook_reachable"], true);
        assert_eq!(json["contracts"][0]["contract_found"], false);
        assert!(json["contracts"][1].get("webhook_reachable").is_none());
    }

    #[test]
    fn debug_output_redacts_webhook_secret() {
        let mut cfg = fixed_config();
        cfg.contracts[0].webhook_secret = Some("super-secret".into());
        let dumped = format!("{:?}", cfg);
        assert!(!dumped.contains("super-secret"), "Debug leaked secret: {}", dumped);
        assert!(dumped.contains("<redacted>"));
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

const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(2);

async fn read_local_http_status(addr: std::net::SocketAddr, path: &str) -> Result<u16> {
    if !addr.ip().is_loopback() {
        anyhow::bail!(
            "healthcheck endpoint {} must use a loopback address, got {}",
            path,
            addr
        );
    }

    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut socket = tokio::time::timeout(HEALTHCHECK_TIMEOUT, tokio::net::TcpStream::connect(addr))
        .await
        .with_context(|| format!("timed out connecting to {} at {}", path, addr))?
        .with_context(|| format!("could not connect to {} at {}", path, addr))?;
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        path
    );
    tokio::time::timeout(HEALTHCHECK_TIMEOUT, socket.write_all(request.as_bytes()))
        .await
        .with_context(|| format!("timed out sending healthcheck request to {}", path))?
        .with_context(|| format!("failed to send healthcheck request to {}", path))?;

    let mut reader = BufReader::new(socket);
    let mut status_line = String::new();
    let bytes_read = tokio::time::timeout(HEALTHCHECK_TIMEOUT, reader.read_line(&mut status_line))
        .await
        .with_context(|| format!("timed out waiting for {} response", path))?
        .with_context(|| format!("failed to read {} response", path))?;
    if bytes_read == 0 {
        anyhow::bail!("{} endpoint at {} closed without an HTTP response", path, addr);
    }

    status_line
        .split_whitespace()
        .nth(1)
        .with_context(|| format!("{} endpoint returned a malformed HTTP status line", path))?
        .parse()
        .with_context(|| format!("{} endpoint returned a malformed HTTP status", path))
}

async fn check_health_endpoints(
    metrics_addr: Option<std::net::SocketAddr>,
    stream_addr: Option<std::net::SocketAddr>,
) -> Result<()> {
    if let Some(addr) = metrics_addr {
        let status = read_local_http_status(addr, "/metrics").await?;
        if status != 200 {
            anyhow::bail!(
                "healthcheck failed: /metrics at {} returned HTTP {}",
                addr,
                status
            );
        }
    }

    if let Some(addr) = stream_addr {
        let status = read_local_http_status(addr, "/stream").await?;
        if status != 200 && !matches!(status, 401 | 403) {
            anyhow::bail!(
                "healthcheck failed: /stream at {} returned HTTP {}",
                addr,
                status
            );
        }
    }

    Ok(())
}

fn load_config(path: &Path) -> Result<AppConfig> {
    let config_error = match AppConfig::from_file(path) {
        Ok(config) => return Ok(config),
        Err(error) => error,
    };

    let span = config_error
        .chain()
        .find_map(|cause| cause.downcast_ref::<TomlSourceSpan>())
        .map(|span| span.range.clone());
    let Some(span) = span else {
        return Err(config_error);
    };

    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read config file '{}' to render its error", path.display()))?;
    let source = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    if span.start > span.end
        || span.end > source.len()
        || !source.is_char_boundary(span.start)
        || !source.is_char_boundary(span.end)
    {
        return Err(config_error);
    }

    let message = config_error
        .chain()
        .filter(|cause| cause.downcast_ref::<TomlSourceSpan>().is_none())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ");
    let line_start = source[..span.start]
        .rfind('\n')
        .map_or(0, |index| index + 1);
    let line_end = source[span.start..]
        .find('\n')
        .map_or(source.len(), |offset| span.start + offset);
    let line_number = source[..line_start].bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = source[line_start..span.start].chars().count() + 1;
    let excerpt = &source[line_start..line_end];
    let diagnostic = format!(
        "{}\n{}:{}:{}\n{}\n{}^",
        message,
        path.display(),
        line_number,
        column,
        excerpt,
        " ".repeat(column.saturating_sub(1))
    );
    Err(anyhow::anyhow!(diagnostic))
}

async fn validate_webhook_dns(config: &AppConfig) -> Result<()> {
    let contracts = config.contracts.clone();
    tokio::task::spawn_blocking(move || txwatch_config::resolve_webhook_hosts(&contracts))
        .await
        .context("webhook DNS validation task failed")?
        .map(|_| ())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Schema and list-rules output are machine-readable: do not initialize stdout logging for them.
    // A JSON dry-run report must also keep stdout free of log lines.
    let json_report = matches!(
        &cli.command,
        Command::Watch { poll_once: true, dry_run: true, report: OutputFormat::Json, .. }
    );
    if !matches!(&cli.command, Command::Schema | Command::ListRules { .. }) && !json_report {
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
        Command::Validate { check_webhooks, check_contracts, output } => {
            let cfg = AppConfig::from_file(&cli.config)?;

            let mut checks = vec![ContractChecks::default(); cfg.contracts.len()];
            if check_webhooks || check_contracts {
                let client = check_http_client()?;
                if check_webhooks {
                    for (check, ok) in checks.iter_mut().zip(check_all_webhooks(&client, &cfg.contracts).await) {
                        check.webhook_reachable = Some(ok);
                    }
                }
                if check_contracts {
                    for (check, found) in checks.iter_mut().zip(check_all_contracts(&client, &cfg.contracts).await) {
                        check.contract_found = found;
                    }
                }
            }

            match output {
                OutputFormat::Text => print!("{}", ValidateSummary { config: &cfg }),
                OutputFormat::Json => println!(
                    "{}",
                    serde_json::to_string_pretty(&validate_json(&cfg, &checks))
                        .context("failed to serialise validate output")?
                ),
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

                    // Issue #682: also verify that any rule parameters referencing
                    // Soroban function names correspond to functions actually
                    // observed being invoked on this contract on-chain. This is a
                    // best-effort check (Horizon only reports functions that have
                    // been called at least once in its retention window), so it
                    // only warns rather than failing validation outright.
                    let configured_names = rule_function_names(&c.rules);
                    if !configured_names.is_empty() {
                        match fetch_observed_function_names(&client, horizon, &c.contract_id).await
                        {
                            Ok(observed) if !observed.is_empty() => {
                                for name in &configured_names {
                                    if !observed.contains(name) {
                                        warn!(
                                            contract = %c.label,
                                            function_name = %name,
                                            "rule references a function name never observed being invoked on this contract; check for typos"
                                        );
                                    }
                                }
                            }
                            Ok(_) => {
                                tracing::debug!(contract = %c.label, "no invoke_host_function operations observed yet; skipping function-name check");
                            }
                            Err(e) => {
                                warn!(contract = %c.label, error = %e, "could not verify rule function parameters against contract invocation history");
                            }
                        }
                    }
                }
            }
            Ok(())
        }

        Command::Healthcheck {
            metrics_addr,
            stream_addr,
        } => {
            check_container_process()?;
            check_health_endpoints(metrics_addr, stream_addr).await
        }

        Command::TestWebhook { url, label, secret, timeout } => {
            let cfg = load_config(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            let first_contract = cfg.contracts.first().ok_or_else(|| {
                anyhow::anyhow!("config has no contracts; cannot derive network for test-webhook")
            })?;

            // Prefer the explicit --secret flag, otherwise fall back to the
            // webhook_secret configured for the first contract.
            let secret = secret.or_else(|| {
                first_contract
                    .webhook_secret
                    .as_ref()
                    .map(|s| s.expose_secret().to_owned())
            });

            // A test webhook is not part of a real poll cycle, so generate a
            // fresh correlation id unless the caller supplied one explicitly.
            let cycle_id = cycle_id.unwrap_or_else(txwatch_poller::new_cycle_id);

            let client = Client::builder()
                .timeout(Duration::from_secs(timeout))
                .build()
                .context("failed to build HTTP client")?;

            info!(url = %url, timeout_secs = timeout, cycle_id = %cycle_id, "sending test webhook");
            send_webhook_once_with_cycle_id(
                &client,
                &url,
                &payload,
                secret.as_deref(),
                Some(&cycle_id),
            )
            .await
            .with_context(|| format!("test webhook to '{}' failed", url))?;

            match secret.as_deref() {
                Some(s) => {
                    let body = serde_json::to_vec(&payload)?;
                    let signature = txwatch_notifier::sign_payload(s, &body);
                    println!("X-TxWatch-Signature: {}", signature);
                    println!(
                        "Test webhook delivered successfully to {} (signed with HMAC-SHA256{})",
                        url,
                        if compress { ", gzip-compressed" } else { "" }
                    );
                }
                None => {
                    println!(
                        "Test webhook delivered successfully to {} (unsigned{})",
                        url,
                        if compress { ", gzip-compressed" } else { "" }
                    );
                }
            }
            Ok(())
        }

        Command::ReplayDeadLetter { url_override, dry_run } => {
            let cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;
            let path = cfg.dead_letter_file.clone().ok_or_else(|| {
                anyhow::anyhow!(
                    "dead_letter_file is not configured; enable it in {} to use replay-dead-letter",
                    cli.config.display()
                )
            })?;

            if !path.exists() {
                println!("No dead-letter entries at {}", path.display());
                return Ok(());
            }

            let raw = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read dead-letter file '{}'", path.display()))?;

            let mut entries: Vec<(String, txwatch_notifier::DeadLetterEntry)> = Vec::new();
            for (idx, line) in raw.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<txwatch_notifier::DeadLetterEntry>(line) {
                    Ok(entry) => entries.push((line.to_string(), entry)),
                    Err(e) => warn!(line = idx + 1, error = %e, "skipping malformed dead-letter line"),
                }
            }

            if entries.is_empty() {
                println!("No dead-letter entries at {}", path.display());
                return Ok(());
            }

            if dry_run {
                println!("{} queued dead-letter entr{}:", entries.len(), if entries.len() == 1 { "y" } else { "ies" });
                for (_, entry) in &entries {
                    let target = url_override.as_deref().unwrap_or(&entry.url);
                    println!(
                        "  contract={} attempts={} first_attempt={} target={} last_error={}",
                        entry.contract_id,
                        entry.attempts,
                        entry.first_attempt_iso,
                        target,
                        entry.last_error
                    );
                }
                return Ok(());
            }

            let client = build_client(Duration::from_secs(15))
                .context("failed to build HTTP client")?;

            let mut remaining: Vec<String> = Vec::new();
            let mut replayed = 0usize;
            let mut failed = 0usize;

            for (line, entry) in entries {
                let target = url_override.as_deref().unwrap_or(&entry.url);
                // Reuse the original transport settings (secret) when the contract is still configured.
                let secret = cfg
                    .contracts
                    .iter()
                    .find(|c| c.contract_id == entry.contract_id)
                    .and_then(|c| c.webhook_secret.as_ref())
                    .map(|s| s.expose_secret().to_owned());

                match send_webhook_once(&client, target, &entry.payload, secret.as_deref()).await {
                    Ok(()) => {
                        replayed += 1;
                        info!(contract = %entry.contract_id, url = %target, "dead-letter entry replayed");
                    }
                    Err(e) => {
                        failed += 1;
                        warn!(contract = %entry.contract_id, url = %target, error = %e, "dead-letter replay failed; retaining entry");
                        remaining.push(line);
                    }
                }
            }

            // Atomically rewrite the dead-letter file with only the entries that failed.
            let tmp_path = path.with_extension("jsonl.tmp");
            let mut contents = String::new();
            for line in &remaining {
                contents.push_str(line);
                contents.push('\n');
            }
            std::fs::write(&tmp_path, contents)
                .with_context(|| format!("failed to write temporary dead-letter file '{}'", tmp_path.display()))?;
            std::fs::rename(&tmp_path, &path)
                .with_context(|| format!("failed to replace dead-letter file '{}'", path.display()))?;

            println!(
                "Replayed {} dead-letter entr{}, {} retained",
                replayed,
                if replayed == 1 { "y" } else { "ies" },
                failed
            );
            if failed > 0 {
                return Err(anyhow::anyhow!("{} dead-letter entr{} failed to replay", failed, if failed == 1 { "y" } else { "ies" }));
            }
            Ok(())
        }

        Command::ListRules { output, check_docs, docs } => {
            match output {
                OutputFormat::Text => print!("{}", render_rules_table()),
                OutputFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&list_rules_json())?)
                }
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

        Command::Import { from, output } => {
            let raw = std::fs::read_to_string(&from)
                .with_context(|| format!("failed to read import file '{}'", from.display()))?;
            let doc: ImportDocument = serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse JSON import file '{}'", from.display()))?;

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

        Command::Cursor { subcommand } => {
            let cfg = AppConfig::from_file(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;

            let cursor_file = cfg.cursor_file.as_ref()
                .context("cursor_file is not configured in config")?;

            match subcommand {
                CursorCommand::List => {
                    // Load cursor map from file (or create empty if doesn't exist)
                    let cursors = if std::path::Path::new(cursor_file).exists() {
                        let raw = std::fs::read_to_string(cursor_file)
                            .with_context(|| format!("failed to read cursor file '{}'", cursor_file))?;
                        serde_json::from_str(&raw)
                            .with_context(|| format!("failed to parse cursor file '{}'", cursor_file))?
                    } else {
                        serde_json::json!({})
                    };

                    // Build a map of contract_id -> label for quick lookup
                    let id_to_label: std::collections::HashMap<_, _> = cfg.contracts
                        .iter()
                        .map(|c| (c.contract_id.clone(), c.label.clone()))
                        .collect();

                    // Print header
                    println!("{:<20} {:<56} {:<15} {}", "Label", "Contract ID", "Status", "Token");
                    println!("{}", "-".repeat(100));

                    // Print configured contracts with their cursors
                    for contract in &cfg.contracts {
                        let token = cursors.get(&contract.contract_id)
                            .and_then(|v| v.get("token"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("(not yet set)");
                        println!("{:<20} {:<56} {:<15} {}", 
                            contract.label, contract.contract_id, "configured", token);
                    }

                    // Print orphaned cursors (in file but not in config)
                    let configured_ids: std::collections::HashSet<_> = cfg.contracts
                        .iter()
                        .map(|c| c.contract_id.clone())
                        .collect();

                    if let Some(cursor_obj) = cursors.as_object() {
                        for (id, _) in cursor_obj.iter() {
                            if !configured_ids.contains(id) {
                                println!("{:<20} {:<56} {:<15} (orphaned)",
                                    "(unknown)", id);
                            }
                        }
                    }
                    Ok(())
                }

                CursorCommand::Reset { contract, to, show_after } => {
                    // Load cursor map from file (or create empty if doesn't exist)
                    let mut cursors: serde_json::Value = if std::path::Path::new(cursor_file).exists() {
                        let raw = std::fs::read_to_string(cursor_file)
                            .with_context(|| format!("failed to read cursor file '{}'", cursor_file))?;
                        serde_json::from_str(&raw)
                            .with_context(|| format!("failed to parse cursor file '{}'", cursor_file))?
                    } else {
                        serde_json::json!({})
                    };

                    // Determine which contract(s) to reset
                    let ids_to_reset: Vec<String> = if let Some(selector) = contract {
                        // Find by label or exact ID match
                        let found = cfg.contracts.iter()
                            .find(|c| c.label == selector || c.contract_id == selector)
                            .map(|c| c.contract_id.clone());
                        
                        match found {
                            Some(id) => vec![id],
                            None => {
                                return Err(anyhow::anyhow!(
                                    "contract '{}' not found in config (not a label or contract_id)",
                                    selector
                                ));
                            }
                        }
                    } else {
                        // Reset all configured contracts
                        cfg.contracts.iter().map(|c| c.contract_id.clone()).collect()
                    };

                    // Reset cursors
                    let count = ids_to_reset.len();
                    for id in &ids_to_reset {
                        let cursor_obj = cursors.get_mut(id)
                            .or_else(|| {
                                cursors[id] = serde_json::json!({});
                                cursors.get_mut(id)
                            })
                            .and_then(|v| v.as_object_mut())
                            .context("cursor entry is not an object")?;
                        
                        cursor_obj["token"] = serde_json::json!(to);
                    }

                    // Write atomically using temp file
                    let temp_file = format!("{}.tmp", cursor_file);
                    let json_str = serde_json::to_string_pretty(&cursors)?;
                    std::fs::write(&temp_file, &json_str)
                        .with_context(|| format!("failed to write temp cursor file '{}'", temp_file))?;
                    
                    std::fs::rename(&temp_file, cursor_file)
                        .with_context(|| format!("failed to rename temp cursor file to '{}'", cursor_file))?;

                    println!("Reset {} cursor(s) to '{}'", count, to);

                    if show_after {
                        println!("\nCursors after reset:");
                        for id in &ids_to_reset {
                            if let Some(label) = cfg.contracts.iter().find(|c| c.contract_id == *id).map(|c| &c.label) {
                                let token = cursors.get(id)
                                    .and_then(|v| v.get("token"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("(error)");
                                println!("  {}: {}", label, token);
                            }
                        }
                    }
                    Ok(())
                }
            }
        }

        Command::Watch {
            dry_run,
            from_beginning,
            poll_once,
            ops_addr,
            stream_addr,
            stream_token,
            stream_signing_secret,
            contracts,
            check_contracts,
            report,
        } => {
            let mut cfg = load_config(&cli.config)
                .with_context(|| format!("failed to load config from {}", cli.config.display()))?;

            if let Some(labels) = &contracts {
                apply_contract_label_filter(&mut cfg, labels)?;
            }

            if check_contracts {
                let client = check_http_client()?;
                check_all_contracts(&client, &cfg.contracts).await;
            }

            info!("\n{}", StartupBanner { config: &cfg });

            if stream_addr.is_some() {
                warn!("--stream-addr is deprecated; use --ops-addr to serve /metrics and /stream on one listener");
            }

            if poll_once {
                let failed = txwatch_poller::run_once(cfg, dry_run).await?;
                let cycle_id = txwatch_poller::last_cycle_id();
                info!(failed, cycle_id = %cycle_id, "poll-once: single cycle complete");
                if dry_run {
                    let report = txwatch_poller::last_dry_run_report();
                    match report {
                        OutputFormat::Text => print!("{}", render_dry_run_report(&report)),
                        OutputFormat::Json => {
                            println!("{}", serde_json::to_string_pretty(&dry_run_report_json(&report))?)
                        }
                    }
                }
                return Ok(());
            }

            run_watch(
                cli.config,
                cfg,
                dry_run,
                from_beginning,
                stream_addr,
                stream_token,
                stream_signing_secret,
            )
            .await
        }
    }
}

/// Filters `cfg.contracts` down to only those whose `label` is present in
/// `labels` (exact match, case-sensitive). Semantics:
/// - An empty `labels` list is treated as "no filter requested" (a no-op),
///   matching the behavior before `--contracts` was passed at all.
/// - A `labels` entry that matches zero configured contracts is reported by
///   name in the returned error, rather than being silently ignored.
/// - If every contract ends up filtered out, that is also an error (running
///   `watch` with zero contracts is never useful and likely indicates a typo).
fn apply_contract_label_filter(cfg: &mut AppConfig, labels: &[String]) -> Result<()> {
    if labels.is_empty() {
        return Ok(());
    }

    let known: std::collections::HashSet<&str> =
        cfg.contracts.iter().map(|c| c.label.as_str()).collect();
    let unknown: Vec<&String> = labels.iter().filter(|l| !known.contains(l.as_str())).collect();
    if !unknown.is_empty() {
        let unknown_list = unknown
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let available = cfg
            .contracts
            .iter()
            .map(|c| c.label.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        anyhow::bail!(
            "--contracts specified unknown label(s): {unknown_list} (available labels: {available})"
        );
    }

    cfg.contracts.retain(|c| labels.iter().any(|l| l == &c.label));

    if cfg.contracts.is_empty() {
        anyhow::bail!("--contracts filter matched zero contracts; nothing to watch");
    }

    Ok(())
}

/// Collects every Soroban function name referenced by a contract's configured
/// rules (`FunctionCalled`, `FunctionCallCount`, `AdminFunctionCalled`), for
/// use by `validate --check-contracts` (Issue #682).
fn rule_function_names(rules: &[AlertRule]) -> std::collections::HashSet<String> {
    let mut names = std::collections::HashSet::new();
    for rule in rules {
        match rule {
            AlertRule::FunctionCalled { function_name, .. } => {
                names.insert(function_name.clone());
            }
            AlertRule::FunctionCallCount { function_name, .. } => {
                names.insert(function_name.clone());
            }
            AlertRule::AdminFunctionCalled { function_names, .. } => {
                names.extend(function_names.iter().cloned());
            }
            _ => {}
        }
    }
    names
}

/// Fetches recent `invoke_host_function` operations for `contract_id` from
/// Horizon and returns the distinct Soroban function names observed.
///
/// This is a best-effort heuristic: Horizon's operations endpoint only
/// returns transactions within its retention window, and the `function`
/// field is only present on `invoke_host_function` operations. A function
/// that exists on the contract but hasn't been called recently will not show
/// up here, which is why callers only warn rather than hard-fail on a
/// mismatch.
async fn fetch_observed_function_names(
    client: &Client,
    horizon: &str,
    contract_id: &str,
) -> Result<std::collections::HashSet<String>> {
    let url = format!(
        "{}/accounts/{}/operations?order=desc&limit=200",
        horizon.trim_end_matches('/'),
        contract_id
    );
    let resp = client.get(&url).send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("Horizon returned HTTP {} for {}", resp.status(), url);
    }
    let body: serde_json::Value = resp.json().await?;
    let mut names = std::collections::HashSet::new();
    if let Some(records) = body
        .pointer("/_embedded/records")
        .and_then(|v| v.as_array())
    {
        for record in records {
            if record.get("type").and_then(|t| t.as_str()) == Some("invoke_host_function") {
                if let Some(fname) = record.get("function").and_then(|f| f.as_str()) {
                    names.insert(fname.to_string());
                }
            }
        }
    }
    Ok(names)
}

/// Runs the continuous watch loop (default behavior).
async fn run_watch(
    config_path: PathBuf,
    cfg: AppConfig,
    dry_run: bool,
    from_beginning: bool,
    ops_addr: Option<std::net::SocketAddr>,
    stream_addr: Option<std::net::SocketAddr>,
    stream_token: Option<String>,
    stream_signing_secret: Option<String>,
) -> Result<()> {
    // Issue #681: the cursor store is not safe for concurrent writers. Take an
    // exclusive process-level lock on the configured cursor_file (if any) so a
    // second poller instance pointed at the same cursor_file fails fast at
    // startup instead of silently racing writes with this one. The guard is
    // held for the lifetime of `run_watch` (i.e. the whole watch loop) and
    // released automatically on return/panic/process exit.
    let _cursor_lock = match &cfg.cursor_file {
        Some(path) => Some(
            txwatch_poller::cursor::CursorFileLock::acquire(path)
                .context("failed to acquire single-writer lock on cursor_file")?,
        ),
        None => None,
    };

    // The hot-reload watcher keeps its own copy (AppConfig is not Clone).
    let shared = Arc::new(RwLock::new(load_config(&config_path)?));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    spawn_config_watcher(config_path, Arc::clone(&shared), shutdown_rx.clone());

    // Keep the sender alive for the lifetime of the watch loop.
    let (_alert_tx, alert_rx) = tokio::sync::broadcast::channel::<String>(256);
    if let Some(addr) = stream_addr {
        stream::run_sse_server(addr, stream_token, stream_signing_secret, alert_rx).await?;
    }

    let poller = tokio::spawn(txwatch_poller::run_with_options(
        cfg,
        dry_run,
        from_beginning,
        shutdown_rx,
    ));

    // The poller records the correlation id of the most recent cycle; expose it
    // so the shutdown summary log can be joined with the cycle's other lines.
    let last_cycle_id = txwatch_poller::last_cycle_id();
    info!(cycle_id = %last_cycle_id, "watch loop started");

    tokio::signal::ctrl_c().await.ok();
    info!("shutdown signal received");
    let _ = shutdown_tx.send(true);

    // Drain operational listeners so in-flight connections (including SSE
    // writes) finish before the process exits.
    if let Some(task) = ops_task {
        task.await.context("ops server task panicked")??;
    }
    if let Some(task) = sse_task {
        task.await.context("sse server task panicked")??;
    }

    let failed = poller.await.context("poller task panicked")??;
    let cycle_id = txwatch_poller::last_cycle_id();
    info!(failed, cycle_id = %cycle_id, "watch loop stopped");
    Ok(())
}
