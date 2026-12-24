//! Schema generation tests: determinism, committed-snapshot drift detection,
//! tagged rule variants, and feature-independence of the exported schema.

use std::{collections::BTreeSet, fs, path::PathBuf, process::Command};

use serde_json::{json, Value};
use txwatch_config::{AlertRule, AppConfig, Network};

fn schema() -> Value {
    serde_json::to_value(AppConfig::json_schema()).expect("schema should serialize to JSON")
}

fn required_fields(value: &Value) -> BTreeSet<&str> {
    value["required"]
        .as_array()
        .expect("schema should declare required fields")
        .iter()
        .map(|field| field.as_str().expect("required field should be a string"))
        .collect()
}

fn rule_variant(tag: &str) -> Value {
    let schema = schema();
    let rule = &schema["definitions"]["AlertRule"];
    rule.get("oneOf")
        .or_else(|| rule.get("anyOf"))
        .and_then(Value::as_array)
        .expect("rules should be described by tagged alternatives")
        .iter()
        .find(|variant| variant["properties"]["type"]["enum"] == json!([tag]))
        .unwrap_or_else(|| panic!("missing schema for rule variant {tag}"))
        .clone()
}

#[test]
fn schema_describes_required_config_fields_and_nested_contracts() {
    let schema = schema();
    assert_eq!(schema["$schema"], "http://json-schema.org/draft-07/schema#");
    assert_eq!(schema["title"], "AppConfig");
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        required_fields(&schema),
        BTreeSet::from(["contracts", "poll_interval_seconds"])
    );
    assert_eq!(
        schema["properties"]["poll_interval_seconds"]["type"],
        "integer"
    );
    assert_eq!(schema["properties"]["contracts"]["type"], "array");
    assert_eq!(
        schema["properties"]["contracts"]["items"]["$ref"],
        "#/definitions/WatchedContract"
    );

    let contract = &schema["definitions"]["WatchedContract"];
    assert_eq!(contract["additionalProperties"], false);
    assert_eq!(
        required_fields(contract),
        BTreeSet::from(["contract_id", "label", "network", "rules", "webhook_url"])
    );
}

#[test]
fn schema_preserves_optional_fields_defaults_and_skipped_fields() {
    let schema = schema();
    assert!(!required_fields(&schema).contains("cursor_file"));
    assert!(!required_fields(&schema).contains("webhook_timeout_seconds"));
    assert_eq!(
        schema["properties"]["webhook_timeout_seconds"]["default"],
        15
    );
    assert_eq!(
        schema["properties"]["horizon_startup_check"]["default"],
        false
    );
    // #703: the XDR-reference knob is optional at both levels and defaults off.
    assert_eq!(schema["properties"]["include_xdr_refs"]["default"], false);

    let contract = &schema["definitions"]["WatchedContract"];
    let properties = contract["properties"]
        .as_object()
        .expect("contract should have properties");
    assert!(!properties.contains_key("test_horizon_base_url"));
    assert!(properties.contains_key("horizon_url"));
    assert!(properties.contains_key("webhook_secret"));
    assert!(properties.contains_key("include_xdr_refs"));
    assert_eq!(properties["include_xdr_refs"]["default"], false);
    assert!(!required_fields(contract).contains("horizon_url"));
    assert!(!required_fields(contract).contains("webhook_secret"));
    assert_eq!(properties["enabled"]["default"], true);
    assert_eq!(properties["webhook_compress"]["default"], false);
    assert_eq!(properties["webhook_rule_filter"]["default"], json!([]));
}

#[test]
fn schema_documents_contracts_dir_and_https_webhook_options() {
    let schema = schema();
    let properties = schema["properties"]
        .as_object()
        .expect("AppConfig should have properties");

    assert!(
        properties.contains_key("contracts_dir"),
        "schema should document the optional contracts_dir knob"
    );
    assert!(
        !required_fields(&schema).contains("contracts_dir"),
        "contracts_dir should be optional"
    );
    assert_eq!(schema["properties"]["contracts_dir"]["type"], "string");

    assert!(
        properties.contains_key("require_https_webhooks"),
        "schema should document the global require_https_webhooks flag"
    );
    assert!(
        !required_fields(&schema).contains("require_https_webhooks"),
        "require_https_webhooks should be optional"
    );
    assert_eq!(
        schema["properties"]["require_https_webhooks"]["type"],
        "boolean"
    );
    assert_eq!(
        schema["properties"]["require_https_webhooks"]["default"],
        false
    );

    let contract = &schema["definitions"]["WatchedContract"];
    let contract_properties = contract["properties"]
        .as_object()
        .expect("contract should have properties");
    assert!(
        contract_properties.contains_key("webhook_require_https"),
        "schema should document the per-contract webhook_require_https override"
    );
    assert!(
        !required_fields(contract).contains("webhook_require_https"),
        "webhook_require_https should be optional"
    );
    assert_eq!(
        contract_properties["webhook_require_https"]["type"],
        "boolean"
    );
}

#[test]
fn schema_uses_serde_network_names() {
    let schema = schema();
    let values = schema["definitions"]["Network"]["enum"]
        .as_array()
        .expect("network should be an enum");
    assert_eq!(
        values,
        &vec![json!("mainnet"), json!("testnet"), json!("futurenet")]
    );
    for value in values {
        serde_json::from_value::<Network>(value.clone())
            .expect("schema network values should deserialize");
    }
}

#[test]
fn schema_describes_tagged_rule_variants_and_their_required_parameters() {
    let cases: Vec<(Value, Vec<&str>)> = vec![
        (json!({"type": "AnyTransaction"}), vec!["type"]),
        (json!({"type": "TransactionFailed"}), vec!["type"]),
        (json!({"type": "InsufficientFunds"}), vec!["type"]),
        (json!({"type": "SorobanInvocation"}), vec!["type"]),
        (
            json!({"type": "LargeTransfer", "threshold_xlm": 100}),
            vec!["type"],
        ),
        (
            json!({"type": "FunctionCalled", "function_name": "withdraw"}),
            vec!["type", "function_name"],
        ),
        (
            json!({"type": "FunctionCallCount", "function_name": "withdraw", "min_count": 2}),
            vec!["type", "function_name", "min_count"],
        ),
        (
            json!({"type": "AdminFunctionCalled", "function_names": ["upgrade"]}),
            vec!["type", "function_names"],
        ),
        (
            json!({"type": "HighFee", "threshold_stroops": 100}),
            vec!["type"],
        ),
        (
            json!({"type": "SourceAccountMatch", "source_account": "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}),
            vec!["type", "source_account"],
        ),
        (
            json!({"type": "MultiSigThreshold", "min_signers": 2}),
            vec!["type", "min_signers"],
        ),
        (
            json!({"type": "TimeWindow", "hours_utc": "09:00-17:00"}),
            vec!["type", "hours_utc"],
        ),
        (
            json!({"type": "LedgerSequenceRange", "from": 1, "to": 100}),
            vec!["type", "from", "to"],
        ),
    ];

    let schema = schema();
    let rule = &schema["definitions"]["AlertRule"];
    let variants = rule
        .get("oneOf")
        .or_else(|| rule.get("anyOf"))
        .and_then(Value::as_array)
        .expect("rules should be described by tagged alternatives");
    assert_eq!(
        variants.len(),
        cases.len(),
        "catalogue and schema variant counts must stay in lock-step"
    );

    for (input, required) in &cases {
        let tag = input["type"].as_str().expect("rule should have a type");
        let variant = rule_variant(tag);
        assert_eq!(
            required_fields(&variant),
            required.iter().copied().collect::<BTreeSet<_>>()
        );
        serde_json::from_value::<AlertRule>(input.clone())
            .expect("schema rule examples should deserialize");
    }
}

#[test]
fn schema_describes_tls_and_string_maps() {
    let schema = schema();
    let tls = &schema["definitions"]["TlsConfig"];
    assert_eq!(tls["additionalProperties"], false);
    assert_eq!(
        required_fields(tls),
        BTreeSet::from(["client_cert", "client_key"])
    );
    assert_eq!(tls["properties"]["client_cert"]["type"], "string");
    assert!(!required_fields(tls).contains("ca_cert"));

    let properties = &schema["definitions"]["WatchedContract"]["properties"];
    assert_eq!(
        properties["webhook_headers"]["additionalProperties"]["type"],
        "string"
    );
    assert_eq!(properties["tags"]["additionalProperties"]["type"], "string");
}

#[test]
fn schema_generation_is_deterministic() {
    let first =
        serde_json::to_string_pretty(&AppConfig::json_schema()).expect("schema should serialize");
    let second =
        serde_json::to_string_pretty(&AppConfig::json_schema()).expect("schema should serialize");
    assert_eq!(first, second);
}

#[test]
fn schema_matches_committed_snapshot() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/schema.json");
    let raw = fs::read_to_string(path).expect("config/schema.json should exist");
    let snapshot: Value =
        serde_json::from_str(&raw).expect("config/schema.json should contain a valid JSON Schema");
    assert_eq!(
        schema(),
        snapshot,
        "Configuration schema drift detected. Regenerate config/schema.json with: \
         cargo run --locked --quiet -p txwatch-config --example export_schema > config/schema.json"
    );
}

/// Runs the `export_schema` example for the given feature flags and returns its stdout.
fn export_schema_with_features(features: &[&str]) -> Vec<u8> {
    let mut command = Command::new(env!("CARGO"));
    command
        .current_dir(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args([
            "run",
            "--locked",
            "--quiet",
            "-p",
            "txwatch-config",
            "--example",
            "export_schema",
        ]);
    if features.is_empty() {
        command.arg("--no-default-features");
    } else {
        command.args(["--all-features"]);
    }
    let output = command
        .output()
        .expect("schema export example should be runnable");
    assert!(
        output.status.success(),
        "schema export failed with features {features:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// Issue #733: the schema artifact must be byte-identical regardless of which
/// optional/default features are enabled.
#[test]
fn schema_is_byte_identical_across_feature_extremes() {
    let minimal = export_schema_with_features(&[]);
    let full = export_schema_with_features(&["all"]);
    assert_eq!(
        minimal, full,
        "Schema export diverged between --no-default-features and --all-features builds."
    );
}

#[test]
fn schema_marks_webhook_secret_as_write_only_with_env_interpolation_guidance() {
    let schema = schema();
    let secret = &schema["definitions"]["WatchedContract"]["properties"]["webhook_secret"];

    assert_eq!(
        secret["type"], "string",
        "webhook_secret should remain a string property"
    );
    assert_eq!(
        secret["writeOnly"], true,
        "webhook_secret must be annotated as write-only so schema consumers never display it"
    );
    assert_eq!(
        secret["x-secret"], true,
        "webhook_secret must carry the agreed secret annotation"
    );
    assert_eq!(
        secret["format"], "env-interpolation",
        "webhook_secret format should point at ${{VAR_NAME}} interpolation"
    );

    let description = secret["description"]
        .as_str()
        .expect("webhook_secret should document its secret semantics");
    assert!(
        description.contains("${VAR_NAME}"),
        "webhook_secret description should document ${{VAR_NAME}} interpolation, got: {description}"
    );
    assert!(
        description.to_lowercase().contains("secret"),
        "webhook_secret description should explain that the value is a secret, got: {description}"
    );
    assert!(
        secret.get("examples").is_none(),
        "webhook_secret must not document example values that could look like real secrets"
    );
}

#[test]
fn schema_documents_rule_templates_and_expansion_target_shape() {
    let schema = schema();
    let properties = schema["properties"]
        .as_object()
        .expect("AppConfig should have properties");
    assert!(
        properties.contains_key("rule_templates"),
        "schema should document the top-level rule_templates map"
    );
    assert!(!required_fields(&schema).contains("rule_templates"));
    assert_eq!(
        schema["properties"]["rule_templates"]["type"], "object",
        "rule_templates should be a named map"
    );
    assert_eq!(
        schema["properties"]["rule_templates"]["additionalProperties"]["items"]["$ref"],
        "#/definitions/AlertRule",
        "rule_templates values should be arrays of AlertRule definitions"
    );

    let contract = &schema["definitions"]["WatchedContract"];
    let rules = &contract["properties"]["rules"];
    assert_eq!(rules["type"], "array");
    let items = &rules["items"];
    assert!(
        items.get("anyOf").is_some() || items.get("oneOf").is_some(),
        "contract rules should accept template-name strings and inline rule tables"
    );
    let serialized = serde_json::to_string(items).expect("items serialize");
    assert!(serialized.contains("#/definitions/AlertRule"));
    assert!(serialized.contains("\"string\""));
}
