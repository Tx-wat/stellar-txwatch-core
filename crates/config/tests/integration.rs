//! File-based integration tests for config parsing and validation.

use std::path::PathBuf;

use txwatch_config::AppConfig;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crate parent missing")
        .parent()
        .expect("workspace root missing")
        .to_path_buf()
}

fn crate_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn write_temp_config(name: &str, contents: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("{}-{}", std::process::id(), name));
    std::fs::write(&path, contents).expect("failed to write temp config");
    path
}

#[test]
fn example_toml_parses_and_validates_successfully() {
    let path = project_root().join("config").join("example.toml");
    let cfg = AppConfig::from_file(&path)
        .expect("example.toml should parse and validate successfully");

    assert_eq!(cfg.poll_interval_seconds, 10);
    assert!(!cfg.contracts.is_empty(), "example config should define contracts");
    // Template expansion must have produced concrete inline rules.
    for contract in &cfg.contracts {
        assert!(
            !contract.rules.is_empty(),
            "contract '{}' should carry expanded rules",
            contract.label
        );
    }
}

#[test]
fn broken_toml_fixture_fails_with_meaningful_error() {
    let path = crate_fixture_path("broken-example.toml");
    let err = AppConfig::from_file(&path).expect_err("broken TOML fixture should fail");
    let msg = err.to_string();

    assert!(
        msg.contains("threshold_xlm must be > 0"),
        "expected a validation failure, got: {}",
        msg
    );
    assert!(
        msg.contains("contract '"),
        "validation failure should name the offending contract label, got: {}",
        msg
    );
    assert!(
        msg.contains("threshold_xlm"),
        "validation failure should include the offending field path, got: {}",
        msg
    );
}

#[test]
fn rule_templates_expand_to_identical_validated_rules_as_inline() {
    let inline_toml = r#"
poll_interval_seconds = 10

[[contracts]]
label = "Templated"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network = "testnet"
webhook_url = "https://example.com/hook"
rules = ["admin-watch"]

[[contracts]]
label = "Inline"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network = "testnet"
webhook_url = "https://example.com/hook"
rules = [
  { type = "AdminFunctionCalled", function_names = ["set_admin"] },
]

[rule_templates]
admin-watch = [{ type = "AdminFunctionCalled", function_names = ["set_admin"] }]
"#;
    let path = write_temp_config("template-expansion.toml", inline_toml);
    let cfg = AppConfig::from_file(&path).expect("template config should validate");
    let _ = std::fs::remove_file(&path);

    assert_eq!(cfg.contracts.len(), 2);
    assert_eq!(cfg.contracts[0].rules.len(), cfg.contracts[1].rules.len());
    let labels: Vec<String> = cfg
        .contracts
        .iter()
        .flat_map(|contract| {
            contract
                .rules
                .iter()
                .map(|entry| match entry {
                    txwatch_config::RuleEntry::Inline(rule) => rule.label(),
                    txwatch_config::RuleEntry::Template(name) => name.clone(),
                })
        })
        .collect();
    assert!(labels.iter().all(|label| label.starts_with("AdminFunctionCalled")));
}

#[test]
fn unknown_rule_template_reference_names_the_contract() {
    let toml = r#"
poll_interval_seconds = 10

[[contracts]]
label = "MyContract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network = "testnet"
webhook_url = "https://example.com/hook"
rules = ["does-not-exist"]
"#;
    let path = write_temp_config("unknown-template.toml", toml);
    let err = AppConfig::from_file(&path)
        .expect_err("unknown template reference should fail validation");
    let _ = std::fs::remove_file(&path);
    let msg = err.to_string();
    assert!(msg.contains("MyContract"), "got: {msg}");
    assert!(msg.contains("does-not-exist"), "got: {msg}");
}

#[test]
fn duplicate_contract_labels_are_rejected() {
    let toml = r#"
poll_interval_seconds = 10

[[contracts]]
label = "Duplicate"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network = "testnet"
webhook_url = "https://example.com/hook"
rules = [{ type = "AnyTransaction" }]

[[contracts]]
label = "Duplicate"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network = "testnet"
webhook_url = "https://example.com/hook"
rules = [{ type = "AnyTransaction" }]
"#;
    let path = write_temp_config("duplicate-labels.toml", toml);
    let err = AppConfig::from_file(&path)
        .expect_err("duplicate labels should fail validation");
    let _ = std::fs::remove_file(&path);
    assert!(
        err.to_string().contains("duplicate contract label"),
        "got: {err}"
    );
}

/// Build a valid 56-character contract ID starting with `C`.
fn contract_id(index: usize) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut suffix = [b'A'; 8];
    let mut n = index;
    for slot in suffix.iter_mut().rev() {
        *slot = alphabet[n % alphabet.len()];
        n /= alphabet.len();
    }
    let suffix = std::str::from_utf8(&suffix).expect("base32 suffix is valid utf-8");
    format!("C{}{}", "A".repeat(47), suffix)
}

fn config_with_n_contracts(n: usize) -> String {
    let mut cfg = String::from("poll_interval_seconds = 10\n");
    for i in 0..n {
        cfg.push_str(&format!(
            "\n[[contracts]]\nlabel = \"Contract {i}\"\ncontract_id = \"{}\"\nnetwork = \"testnet\"\nwebhook_url = \"https://example.com/hook\"\nrules = [{{ type = \"AnyTransaction\" }}]\n",
            contract_id(i)
        ));
    }
    cfg
}

#[test]
fn accepts_exactly_max_contracts() {
    let toml = config_with_n_contracts(100);
    let path = write_temp_config("max-contracts.toml", &toml);
    let cfg = AppConfig::from_file(&path)
        .expect("config with exactly MAX_CONTRACTS (100) should validate");
    let _ = std::fs::remove_file(&path);
    assert_eq!(cfg.contracts.len(), 100);
}

#[test]
fn rejects_more_than_max_contracts() {
    let toml = config_with_n_contracts(101);
    let path = write_temp_config("over-max-contracts.toml", &toml);
    let err = AppConfig::from_file(&path)
        .expect_err("exceeding MAX_CONTRACTS must fail validation");
    let _ = std::fs::remove_file(&path);
    let msg = err.to_string();
    assert!(msg.contains("too many contracts"), "got: {msg}");
}

#[test]
fn watcher_emits_reload_on_write() {
    let dir = std::env::temp_dir().join(format!("txwatch-reload-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("config.toml");
    std::fs::write(&path, "poll_interval_seconds = 10\n").expect("seed config");

    let watcher = txwatch_config::ConfigWatcher::with_debounce(&path, std::time::Duration::from_millis(50))
        .expect("watcher starts");

    std::fs::write(&path, "poll_interval_seconds = 20\n").expect("rewrite config");
    assert!(
        watcher.wait_for_reload(),
        "expected a debounced reload signal after rewriting the config"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
