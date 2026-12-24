use std::{env, fs, process::Command};

fn txwatch_bin() -> Command {
    // `cargo test` sets CARGO_BIN_EXE_txwatch when the binary is declared in the same workspace.
    let bin = env!("CARGO_BIN_EXE_txwatch");
    Command::new(bin)
}

const VALID_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

const INVALID_CONTRACT_ID_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "NOT_A_VALID_CONTRACT_ID"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

const POLL_INTERVAL_TOO_LARGE_CONFIG: &str = r#"
poll_interval_seconds = 3601

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

const MULTI_CONTRACT_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Alpha Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/alpha"

  [[contracts.rules]]
  type = "AnyTransaction"

[[contracts]]
label       = "Beta Contract"
contract_id = "CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ"
network     = "mainnet"
webhook_url = "https://hooks.example.com/beta"

  [[contracts.rules]]
  type = "TransactionFailed"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

#[test]
fn validate_exits_zero_for_valid_config() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_valid_test.toml");
    fs::write(&path, VALID_CONFIG).unwrap();

    let status = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .status()
        .expect("failed to run txwatch");

    assert_eq!(
        status.code(),
        Some(0),
        "expected exit code 0 for valid config"
    );
}

#[test]
fn validate_prints_all_contract_labels_ids_and_rule_counts() {
    let dir  = env::temp_dir();
    let path = dir.join("txwatch_validate_labels_test.toml");
    fs::write(&path, MULTI_CONTRACT_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success(), "expected exit code 0 for valid config");

    let stdout = String::from_utf8_lossy(&output.stdout);

    // Both contract labels must appear.
    assert!(stdout.contains("Alpha Contract"), "expected 'Alpha Contract' label in output");
    assert!(stdout.contains("Beta Contract"),  "expected 'Beta Contract' label in output");

    // Both contract IDs must appear.
    assert!(
        stdout.contains("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"),
        "expected Alpha contract_id in output"
    );
    assert!(
        stdout.contains("CAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQCAIBAEAQMCJ"),
        "expected Beta contract_id in output"
    );

    // Rule counts: Alpha has 1 rule, Beta has 2 rules.
    assert!(stdout.contains("rules        : 1"), "expected rule count 1 for Alpha");
    assert!(stdout.contains("rules        : 2"), "expected rule count 2 for Beta");
}

#[test]
fn validate_output_includes_rule_label_snapshot() {
    const SNAPSHOT_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
  [[contracts.rules]]
  type = "TransactionFailed"
"#;

    let dir = env::temp_dir();
    let path = dir.join("txwatch_validate_snapshot_test.toml");
    fs::write(&path, SNAPSHOT_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success(), "expected exit code 0 for valid config");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let expected = concat!(
        "Config is valid.\n",
        "  poll_interval_seconds : 10\n",
        "  contracts             : 1\n",
        "\n",
        "  [Stellar Testnet] Test Contract\n",
        "    contract_id  : CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4\n",
        "    webhook_url  : https://hooks.example.com/test\n",
        "    secret       : none\n",
        "    rules        : 2\n",
        "      - AnyTransaction\n",
        "      - TransactionFailed\n",
        "    horizon      : https://horizon-testnet.stellar.org\n",
        "    explorer     : https://stellar.expert/explorer/testnet/contract/CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4\n"
    );

    assert_eq!(stdout, expected);
}

#[test]
fn validate_exits_one_for_invalid_config() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_invalid_test.toml");
    fs::write(&path, "this is not valid toml = = =").unwrap();

    let status = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .status()
        .expect("failed to run txwatch");

    assert_eq!(
        status.code(),
        Some(1),
        "expected exit code 1 for invalid config"
    );
}

#[test]
fn validate_exits_one_for_invalid_contract_id() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_invalid_contract_id_test.toml");
    fs::write(&path, INVALID_CONTRACT_ID_CONFIG).unwrap();

    let status = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .status()
        .expect("failed to run txwatch");

    assert_eq!(
        status.code(),
        Some(1),
        "expected exit code 1 for config with invalid contract ID"
    );
}

#[test]
fn validate_example_config_is_valid() {
    // Resolve the repository root from this crate's manifest directory so the
    // test works regardless of the current working directory.
    let example_config = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("config")
        .join("example.toml");

    assert!(
        example_config.exists(),
        "expected example config at {}",
        example_config.display()
    );

    let output = txwatch_bin()
        .args(["--config", example_config.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_eq!(
        output.status.code(),
        Some(0),
        "expected exit code 0 for config/example.toml, got {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

const MALFORMED_HORIZON_URL_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"
horizon_url = "ws://horizon-testnet.stellar.org"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

const DIVERGENT_HORIZON_URL_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"
horizon_url = "https://horizon-mirror.example.com"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

#[test]
fn validate_rejects_malformed_horizon_url_override() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_malformed_horizon_url_test.toml");
    fs::write(&path, MALFORMED_HORIZON_URL_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_ne!(
        output.status.code(),
        Some(0),
        "expected non-zero exit code for malformed horizon_url override"
    );

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("horizon_url"),
        "expected labelled horizon_url validation error, got:\n{}",
        combined
    );
}

#[test]
fn validate_warns_for_divergent_horizon_url_override() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_divergent_horizon_url_test.toml");
    fs::write(&path, DIVERGENT_HORIZON_URL_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_eq!(
        output.status.code(),
        Some(0),
        "expected exit code 0 for divergent-host horizon_url override\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.to_lowercase().contains("warning"),
        "expected warning for divergent horizon_url override, got:\n{}",
        combined
    );
}

const HTTPS_REQUIRED_HTTP_WEBHOOK_CONFIG: &str = r#"
poll_interval_seconds = 10
require_https_webhooks = true

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "http://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

#[test]
fn validate_rejects_http_webhook_when_https_required() {
    let dir = env::temp_dir();
    let path = dir.join("txwatch_require_https_webhook_test.toml");
    fs::write(&path, HTTPS_REQUIRED_HTTP_WEBHOOK_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_ne!(
        output.status.code(),
        Some(0),
        "expected non-zero exit code for http:// webhook URL when require_https_webhooks is on"
    );

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("webhook_url"),
        "expected labelled webhook_url validation error, got:\n{}",
        combined
    );
    assert!(
        combined.contains("Test Contract"),
        "expected validation error to name the offending contract, got:\n{}",
        combined
    );
}

/// Creates a unique temporary directory for a contracts_dir test.
fn unique_temp_dir(name: &str) -> std::path::PathBuf {
    let dir = env::temp_dir().join(format!(
        "txwatch_{}_{}",
        name,
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn validate_merges_inline_contracts_with_contracts_dir_fragments() {
    let root = unique_temp_dir("contracts_dir_merge");
    let fragments = root.join("conf.d");
    fs::create_dir_all(&fragments).unwrap();

    fs::write(
        fragments.join("10-alpha.toml"),
        r#"
[[contracts]]
label       = "Alpha Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/alpha"

  [[contracts.rules]]
  type = "AnyTransaction"
"#,
    )
    .unwrap();

    fs::write(
        fragments.join("20-beta.toml"),
        r#"
[[contracts]]
label       = "Beta Contract"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network     = "mainnet"
webhook_url = "https://hooks.example.com/beta"

  [[contracts.rules]]
  type = "TransactionFailed"
"#,
    )
    .unwrap();

    let main_path = root.join("config.toml");
    fs::write(
        &main_path,
        r#"
poll_interval_seconds = 10
contracts_dir = "conf.d"

[[contracts]]
label       = "Inline Contract"
contract_id = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC"
network     = "testnet"
webhook_url = "https://hooks.example.com/inline"

  [[contracts.rules]]
  type = "AnyTransaction"
"#,
    )
    .unwrap();

    let output = txwatch_bin()
        .args(["--config", main_path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_eq!(
        output.status.code(),
        Some(0),
        "expected exit code 0 for merged config\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Inline Contract"), "expected inline contract in output");
    assert!(stdout.contains("Alpha Contract"), "expected fragment contract in output");
    assert!(stdout.contains("Beta Contract"), "expected fragment contract in output");
    assert!(
        stdout.contains("contracts             : 3"),
        "expected 3 merged contracts, got:\n{}",
        stdout
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn validate_rejects_duplicate_labels_across_fragments_naming_fragment() {
    let root = unique_temp_dir("contracts_dir_duplicate");
    let fragments = root.join("conf.d");
    fs::create_dir_all(&fragments).unwrap();

    let duplicate_fragment = "20-duplicate.toml";
    fs::write(
        fragments.join("10-first.toml"),
        r#"
[[contracts]]
label       = "Shared Label"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/first"

  [[contracts.rules]]
  type = "AnyTransaction"
"#,
    )
    .unwrap();

    fs::write(
        fragments.join(duplicate_fragment),
        r#"
[[contracts]]
label       = "Shared Label"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network     = "testnet"
webhook_url = "https://hooks.example.com/second"

  [[contracts.rules]]
  type = "AnyTransaction"
"#,
    )
    .unwrap();

    let main_path = root.join("config.toml");
    fs::write(
        &main_path,
        r#"
poll_interval_seconds = 10
contracts_dir = "conf.d"
"#,
    )
    .unwrap();

    let output = txwatch_bin()
        .args(["--config", main_path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert_ne!(
        output.status.code(),
        Some(0),
        "expected non-zero exit code for duplicate labels across fragments"
    );

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("Shared Label"),
        "expected duplicate label to be named in error, got:\n{}",
        combined
    );
    assert!(
        combined.contains(duplicate_fragment),
        "expected offending fragment '{}' to be named in error, got:\n{}",
        duplicate_fragment,
        combined
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn version_flag_prints_cargo_pkg_version() {
    let output = txwatch_bin()
        .arg("--version")
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success(), "expected exit code 0 for --version");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(env!("CARGO_PKG_VERSION")),
        "expected --version output to contain version {}, got: {}",
        env!("CARGO_PKG_VERSION"),
        stdout
    );
}

// ── Issue #530: validate --output json ────────────────────────────────────────

#[test]
fn validate_output_json_prints_contracts_array() {
    let path = env::temp_dir().join("txwatch_validate_json_test.toml");
    fs::write(&path, MULTI_CONTRACT_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate", "--output", "json"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success(), "expected exit code 0 for valid config");

    let json: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("stdout should be valid JSON");
    let contracts = json["contracts"].as_array().expect("contracts array");
    assert_eq!(contracts.len(), 2);

    assert_eq!(contracts[0]["label"], "Alpha Contract");
    assert_eq!(contracts[0]["webhook_url"], "https://hooks.example.com/alpha");
    assert_eq!(contracts[0]["rules"], serde_json::json!(["AnyTransaction"]));

    assert_eq!(contracts[1]["label"], "Beta Contract");
    assert_eq!(contracts[1]["webhook_url"], "https://hooks.example.com/beta");
    assert_eq!(
        contracts[1]["rules"],
        serde_json::json!(["TransactionFailed", "AnyTransaction"])
    );
}

#[test]
fn validate_default_output_is_text() {
    let path = env::temp_dir().join("txwatch_validate_default_text_test.toml");
    fs::write(&path, VALID_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.starts_with("Config is valid."), "got: {}", stdout);
    assert!(serde_json::from_str::<serde_json::Value>(&stdout).is_err());
}

#[test]
fn validate_output_json_never_includes_webhook_secret() {
    let config = VALID_CONFIG.replace(
        "webhook_url = \"https://hooks.example.com/test\"",
        "webhook_url = \"https://hooks.example.com/test\"\nwebhook_secret = \"do-not-print-me\"",
    );
    let path = env::temp_dir().join("txwatch_validate_json_secret_test.toml");
    fs::write(&path, config).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate", "--output", "json"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains("do-not-print-me") && !stderr.contains("do-not-print-me"));
    let json: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(json["contracts"][0]["secret"], "set");
}

// ── Issue #525: validate --check-contracts ────────────────────────────────────

fn config_with_horizon(horizon_url: &str) -> String {
    VALID_CONFIG.replace(
        "network     = \"testnet\"",
        &format!("network     = \"testnet\"\nhorizon_url = \"{}\"", horizon_url),
    )
}

const CONTRACT_ID: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

async fn run_check_contracts(status: u16, file_name: &str) -> std::process::Output {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let horizon = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}", CONTRACT_ID)))
        .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({})))
        .expect(1)
        .mount(&horizon)
        .await;

    let config_path = env::temp_dir().join(file_name);
    fs::write(&config_path, config_with_horizon(&horizon.uri())).unwrap();

    let config_arg = config_path.to_str().unwrap().to_string();
    let output = tokio::task::spawn_blocking(move || {
        txwatch_bin()
            .args([
                "--config", &config_arg, "validate", "--check-contracts", "--output", "json",
            ])
            .output()
            .expect("failed to run txwatch")
    })
    .await
    .unwrap();
    let _ = fs::remove_file(&config_path);
    output
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_contracts_warns_but_succeeds_when_contract_not_found() {
    let output = run_check_contracts(404, "txwatch_check_contracts_404.toml").await;

    assert_eq!(output.status.code(), Some(0), "a missing contract must only warn");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not found"), "expected a not-found warning, got: {}", stderr);

    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["contracts"][0]["contract_found"], false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_contracts_reports_found_contract() {
    let output = run_check_contracts(200, "txwatch_check_contracts_200.toml").await;

    assert_eq!(output.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("not found"), "unexpected warning: {}", stderr);

    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["contracts"][0]["contract_found"], true);
/// Every rule variant name that must be present in `list-rules` output.
const ALL_RULE_VARIANTS: &[&str] = &[
    "AnyTransaction",
    "TransactionFailed",
    "ContractInvocation",
    "TokenTransfer",
    "LargeTransfer",
    "ContractEvent",
];

/// Parameter names that must be present in `list-rules` output.
const ALL_RULE_PARAMS: &[&str] = &["threshold", "event_name", "token", "min_amount"];

#[test]
fn list_rules_text_output_lists_all_variants_and_params() {
    let output = txwatch_bin()
        .args(["list-rules"])
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected exit code 0 for list-rules, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);

    for variant in ALL_RULE_VARIANTS {
        assert!(
            stdout.contains(variant),
            "expected text output to contain rule variant '{}', got:\n{}",
            variant,
            stdout
        );
    }

    for param in ALL_RULE_PARAMS {
        assert!(
            stdout.contains(param),
            "expected text output to contain parameter '{}', got:\n{}",
            param,
            stdout
        );
    }
}

#[test]
fn list_rules_json_output_lists_all_variants_and_params() {
    let output = txwatch_bin()
        .args(["list-rules", "--output", "json"])
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected exit code 0 for list-rules --output json, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout).expect("expected list-rules --output json to emit valid JSON");

    let rules = parsed
        .as_array()
        .or_else(|| parsed.get("rules").and_then(|r| r.as_array()))
        .expect("expected JSON output to be an array of rules or an object with a 'rules' array");

    let mut names: Vec<String> = Vec::new();
    for rule in rules {
        let name = rule
            .get("name")
            .or_else(|| rule.get("variant"))
            .or_else(|| rule.get("type"))
            .and_then(|v| v.as_str())
            .expect("expected each rule entry to have a name/variant/type string field");
        names.push(name.to_string());
    }

    for variant in ALL_RULE_VARIANTS {
        assert!(
            names.iter().any(|n| n == variant),
            "expected JSON output to include rule variant '{}', got: {:?}",
            variant,
            names
        );
    }

    for param in ALL_RULE_PARAMS {
        assert!(
            stdout.contains(param),
            "expected JSON output to contain parameter '{}', got:\n{}",
            param,
            stdout
        );
    }
}

/// Runs the docs cross-check script against a given `list-rules` JSON payload and
/// returns whether it succeeded. The script is expected to exit non-zero when the
/// documented rule sections and the JSON output disagree.
fn run_docs_cross_check(json_payload: &str) -> bool {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("scripts")
        .join("check_alert_rules_docs.sh");

    assert!(
        script.exists(),
        "expected docs cross-check script at {}",
        script.display()
    );

    let dir = env::temp_dir();
    let payload_path = dir.join("txwatch_list_rules_crosscheck.json");
    fs::write(&payload_path, json_payload).unwrap();

    let status = Command::new("bash")
        .arg(&script)
        .env("TXWATCH_LIST_RULES_JSON", &payload_path)
        .status()
        .expect("failed to run docs cross-check script");

    status.success()
}

#[test]
fn docs_cross_check_fails_when_documented_variant_missing_from_output() {
    // Produce the real JSON output, then drop one variant to simulate a
    // documented rule that is missing from the command output.
    let output = txwatch_bin()
        .args(["list-rules", "--output", "json"])
        .output()
        .expect("failed to run txwatch");
    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut parsed: serde_json::Value = serde_json::from_str(&stdout).unwrap();

    let rules = parsed
        .as_array_mut()
        .or_else(|| parsed.get_mut("rules").and_then(|r| r.as_array_mut()))
        .expect("expected JSON output to contain a rules array");

    let removed = rules.remove(0);
    let removed_name = removed
        .get("name")
        .or_else(|| removed.get("variant"))
        .or_else(|| removed.get("type"))
        .and_then(|v| v.as_str())
        .unwrap_or("<unknown>")
        .to_string();

    let mutated = serde_json::to_string(&parsed).unwrap();
    assert!(
        !run_docs_cross_check(&mutated),
        "expected docs cross-check to fail when documented variant '{}' is missing from output",
        removed_name
    );
}

#[test]
fn docs_cross_check_fails_when_output_variant_is_undocumented() {
    // Produce the real JSON output, then append a bogus variant that is not
    // documented in docs/alert-rules.md.
    let output = txwatch_bin()
        .args(["list-rules", "--output", "json"])
        .output()
        .expect("failed to run txwatch");
    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut parsed: serde_json::Value = serde_json::from_str(&stdout).unwrap();

    let rules = parsed
        .as_array_mut()
        .or_else(|| parsed.get_mut("rules").and_then(|r| r.as_array_mut()))
        .expect("expected JSON output to contain a rules array");

    rules.push(serde_json::json!({
        "name": "UndocumentedRuleVariant",
        "params": []
    }));

    let mutated = serde_json::to_string(&parsed).unwrap();
    assert!(
        !run_docs_cross_check(&mutated),
        "expected docs cross-check to fail when output contains an undocumented variant"
    );
}
