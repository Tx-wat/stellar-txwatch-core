use std::{env, fs, process::Command};

fn txwatch_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_txwatch"))
}

const VALID_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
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

const MULTI_CONTRACT_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Alpha Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/alpha"

  [[contracts.rules]]
  type = "AnyTransaction"

[[contracts]]
label       = "Beta Contract"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network     = "mainnet"
webhook_url = "https://hooks.example.com/beta"

  [[contracts.rules]]
  type = "TransactionFailed"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

#[test]
fn validate_exits_zero_for_valid_config() {
    let path = env::temp_dir().join("txwatch_valid_test.toml");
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
    let path = env::temp_dir().join("txwatch_validate_labels_test.toml");
    fs::write(&path, MULTI_CONTRACT_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected exit code 0 for valid config"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(
        stdout.contains("Alpha Contract"),
        "expected 'Alpha Contract' label in output"
    );
    assert!(
        stdout.contains("Beta Contract"),
        "expected 'Beta Contract' label in output"
    );
    assert!(
        stdout.contains("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        "expected Alpha contract_id in output"
    );
    assert!(
        stdout.contains("CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
        "expected Beta contract_id in output"
    );
    assert!(
        stdout.contains("rules        : 1"),
        "expected rule count 1 for Alpha"
    );
    assert!(
        stdout.contains("rules        : 2"),
        "expected rule count 2 for Beta"
    );
}

#[test]
fn validate_output_includes_rule_label_snapshot() {
    const SNAPSHOT_CONFIG: &str = r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Test Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"

  [[contracts.rules]]
  type = "AnyTransaction"
  [[contracts.rules]]
  type = "TransactionFailed"
"#;

    let path = env::temp_dir().join("txwatch_validate_snapshot_test.toml");
    fs::write(&path, SNAPSHOT_CONFIG).unwrap();

    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected exit code 0 for valid config"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let expected = concat!(
        "Config is valid.\n",
        "  poll_interval_seconds : 10\n",
        "  contracts             : 1\n",
        "\n",
        "  [Stellar Testnet] Test Contract\n",
        "    contract_id  : CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n",
        "    webhook_url  : https://hooks.example.com/test\n",
        "    secret       : none\n",
        "    rules        : 2\n",
        "      - AnyTransaction\n",
        "      - TransactionFailed\n",
        "    horizon      : https://horizon-testnet.stellar.org\n",
        "    explorer     : https://stellar.expert/explorer/testnet/contract/CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n"
    );

    assert_eq!(stdout, expected);
}

#[test]
fn validate_exits_one_for_invalid_config() {
    let path = env::temp_dir().join("txwatch_invalid_test.toml");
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
    let path = env::temp_dir().join("txwatch_invalid_contract_id_test.toml");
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
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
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
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "https://hooks.example.com/test"
horizon_url = "https://horizon-mirror.example.com"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;

#[test]
fn validate_rejects_malformed_horizon_url_override() {
    let path = env::temp_dir().join("txwatch_malformed_horizon_url_test.toml");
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
fn validate_accepts_divergent_horizon_url_override() {
    let path = env::temp_dir().join("txwatch_divergent_horizon_url_test.toml");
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
}

#[test]
fn version_flag_prints_cargo_pkg_version() {
    let output = txwatch_bin()
        .arg("--version")
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected exit code 0 for --version"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(env!("CARGO_PKG_VERSION")),
        "expected --version output to contain version {}, got: {}",
        env!("CARGO_PKG_VERSION"),
        stdout
    );
}

/// Every rule variant name that must be present in `list-rules` output,
/// sourced from the authoritative catalogue in the CLI crate.
const ALL_RULE_VARIANTS: &[&str] = &[
    "AnyTransaction",
    "TransactionFailed",
    "InsufficientFunds",
    "SorobanInvocation",
    "LargeTransfer",
    "FunctionCalled",
    "FunctionCallCount",
    "AdminFunctionCalled",
    "HighFee",
    "SourceAccountMatch",
    "MultiSigThreshold",
    "TimeWindow",
    "LedgerSequenceRange",
];

/// Parameter names that must be present in `list-rules` output.
const ALL_RULE_PARAMS: &[&str] = &[
    "threshold_xlm",
    "threshold_stroops",
    "function_name",
    "function_names",
    "min_count",
    "min_signers",
    "hours_utc",
    "weekdays",
    "wrap_rule",
    "source_account",
    "from",
    "to",
];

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
    let parsed: serde_json::Value = serde_json::from_str(&stdout)
        .expect("expected list-rules --output json to emit valid JSON");

    let rules = parsed
        .get("rules")
        .and_then(|r| r.as_array())
        .expect("expected JSON output to be an object with a 'rules' array");

    let names: Vec<String> = rules
        .iter()
        .map(|rule| {
            rule.get("variant")
                .and_then(|v| v.as_str())
                .expect("expected each rule entry to have a variant string field")
                .to_string()
        })
        .collect();

    for variant in ALL_RULE_VARIANTS {
        assert!(
            names.iter().any(|n| n == variant),
            "expected JSON output to include rule variant '{}', got: {:?}",
            variant,
            names
        );
    }

    let flattened = stdout.clone();
    for param in ALL_RULE_PARAMS {
        assert!(
            flattened.contains(param),
            "expected JSON output to contain parameter '{}', got:\n{}",
            param,
            flattened
        );
    }
}

#[test]
fn list_rules_markdown_output_matches_committed_docs() {
    let output = txwatch_bin()
        .args(["list-rules", "--output", "markdown"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success());

    let generated = String::from_utf8_lossy(&output.stdout);
    let committed_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("docs")
        .join("generated")
        .join("rule-types.md");
    let committed = fs::read_to_string(&committed_path)
        .unwrap_or_else(|_| panic!("expected committed docs at {}", committed_path.display()));

    assert_eq!(
        generated.trim_end(),
        committed.trim_end(),
        "docs/generated/rule-types.md is out of date; run `make docs` and commit the result"
    );
}

#[test]
fn docs_cross_check_passes_against_committed_alert_rules_doc() {
    let docs_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("docs")
        .join("alert-rules.md");

    let output = txwatch_bin()
        .args([
            "list-rules",
            "--check-docs",
            "--docs",
            docs_path.to_str().unwrap(),
        ])
        .output()
        .expect("failed to run txwatch");

    assert!(
        output.status.success(),
        "expected catalogue/docs cross-check to pass, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
