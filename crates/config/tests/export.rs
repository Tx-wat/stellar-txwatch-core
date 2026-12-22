//! #699: effective-config export — secret redaction and round-trip equivalence.

use std::{collections::HashMap, path::PathBuf};

use txwatch_config::{
    AlertRule, AppConfig, Network, RuleEntry, SecretString, WatchedContract,
    EXPORT_HEADER_PLACEHOLDER, EXPORT_SECRET_PLACEHOLDER,
};

const CONTRACT_A: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTRACT_B: &str = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";
const ACCOUNT: &str = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
const SECRET_CANARY: &str = "SUPER_SECRET_CANARY";
const HEADER_CANARY: &str = "HEADER_SECRET_CANARY";

fn contract(label: &str, contract_id: &str, network: Network) -> WatchedContract {
    WatchedContract {
        label: label.into(),
        contract_id: contract_id.into(),
        network,
        rules: vec![RuleEntry::Inline(AlertRule::AnyTransaction)],
        webhook_url: format!("https://hooks.example.com/{contract_id}"),
        webhook_secret: None,
        webhook_headers: HashMap::new(),
        horizon_url: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        max_alerts_per_minute: None,
        cursor_alias: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        tags: None,
        tls: None,
        webhook_tls_cert_pem: None,
        webhook_rule_filter: Vec::new(),
        webhook_compress: false,
        include_xdr_refs: false,
        enabled: true,
        test_horizon_base_url: None,
    }
}

fn exported_config() -> AppConfig {
    let mut primary = contract("Primary Escrow", CONTRACT_A, Network::Testnet);
    primary.webhook_secret = Some(SecretString::new(SECRET_CANARY));
    primary.webhook_headers = HashMap::from([("X-Sign".to_string(), HEADER_CANARY.to_string())]);
    primary.webhook_compress = true;
    primary.include_xdr_refs = true;
    primary.max_alerts_per_cycle = Some(5);
    primary.alert_cooldown_secs = Some(60);
    primary.max_alerts_per_minute = Some(30);
    primary.cursor_alias = Some("Old Label".into());
    primary.webhook_timeout_seconds = Some(45);
    primary.allow_internal_webhook_urls = Some(true);
    primary.horizon_url = Some("https://horizon-mirror.example.com".into());
    primary.tags = Some(HashMap::from([(
        "team".to_string(),
        "payments".to_string(),
    )]));
    primary.webhook_rule_filter = vec!["AnyTransaction".to_string()];
    primary.rules = vec![
        RuleEntry::Inline(AlertRule::AnyTransaction),
        RuleEntry::Inline(AlertRule::LargeTransfer {
            threshold_xlm: Some(10_000),
            threshold_stroops: None,
        }),
        RuleEntry::Inline(AlertRule::MultiSigThreshold { min_signers: 2 }),
    ];

    let mut secondary = contract("Secondary Vault", CONTRACT_B, Network::Mainnet);
    secondary.enabled = false;
    secondary.rules = vec![RuleEntry::Inline(AlertRule::SourceAccountMatch {
        source_account: ACCOUNT.into(),
    })];

    let mut templates: HashMap<String, Vec<AlertRule>> = HashMap::new();
    templates.insert(
        "admin-watch".to_string(),
        vec![AlertRule::AdminFunctionCalled {
            function_names: vec!["set_admin".into()],
        }],
    );

    AppConfig {
        poll_interval_seconds: 15,
        contracts: vec![primary, secondary],
        rule_templates: templates,
        cursor_file: Some("cursors/exported.json".into()),
        http_pool_max_idle_per_host: Some(20),
        http_tcp_keepalive_secs: Some(45),
        http_connection_verbose: true,
        http_user_agent: Some("txwatch-support/1".into()),
        webhook_timeout_seconds: Some(30),
        max_alerts_per_cycle: Some(50),
        allow_internal_webhook_urls: Some(false),
        horizon_startup_check: true,
        include_xdr_refs: false,
    }
}

#[test]
fn export_toml_redacts_all_secret_material() {
    let toml = exported_config()
        .export_toml()
        .expect("TOML export succeeds");

    assert!(
        !toml.contains(SECRET_CANARY),
        "resolved webhook secret must never appear in the exported TOML"
    );
    assert!(
        !toml.contains(HEADER_CANARY),
        "interpolated webhook header values must never appear in the exported TOML"
    );
    assert!(toml.contains(EXPORT_SECRET_PLACEHOLDER));
    assert!(toml.contains(EXPORT_HEADER_PLACEHOLDER));
}

#[test]
fn export_json_redacts_secret_material_and_keeps_contract_shape() {
    let json = exported_config()
        .export_json()
        .expect("JSON export succeeds");
    assert!(!json.contains(SECRET_CANARY));
    assert!(!json.contains(HEADER_CANARY));

    let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    let contracts = parsed["contracts"]
        .as_array()
        .expect("contracts array survives JSON export");
    assert_eq!(contracts.len(), 2);
    assert_eq!(contracts[0]["label"], "Primary Escrow");
    assert_eq!(contracts[1]["label"], "Secondary Vault");
}

#[test]
fn exported_toml_round_trips_to_an_equivalent_config() {
    let original = exported_config();
    let toml = original.export_toml().expect("TOML export succeeds");

    let path: PathBuf = std::env::temp_dir().join(format!(
        "txwatch_export_roundtrip_{}.toml",
        std::process::id()
    ));
    std::fs::write(&path, &toml).expect("write exported config");

    std::env::set_var("TXWATCH_WEBHOOK_SECRET", SECRET_CANARY);
    std::env::set_var("TXWATCH_WEBHOOK_HEADER_VALUE", HEADER_CANARY);
    let reloaded = AppConfig::from_file(&path).expect("exported TOML re-parses and validates");
    std::env::remove_var("TXWATCH_WEBHOOK_SECRET");
    std::env::remove_var("TXWATCH_WEBHOOK_HEADER_VALUE");
    let _ = std::fs::remove_file(&path);

    // Global knobs.
    assert_eq!(reloaded.poll_interval_seconds, 15);
    assert_eq!(
        reloaded.cursor_file.as_deref(),
        Some("cursors/exported.json")
    );
    assert_eq!(reloaded.http_pool_max_idle_per_host, Some(20));
    assert_eq!(reloaded.http_tcp_keepalive_secs, Some(45));
    assert!(reloaded.http_connection_verbose);
    assert_eq!(
        reloaded.http_user_agent.as_deref(),
        Some("txwatch-support/1")
    );
    assert_eq!(reloaded.webhook_timeout_seconds, Some(30));
    assert_eq!(reloaded.max_alerts_per_cycle, Some(50));
    assert_eq!(reloaded.allow_internal_webhook_urls, Some(false));
    assert!(reloaded.horizon_startup_check);
    assert!(!reloaded.include_xdr_refs, "global default stays off");

    // Rule templates survive with identical rule types.
    let template = reloaded
        .rule_templates
        .get("admin-watch")
        .expect("template table round-trips");
    assert_eq!(template.len(), 1);
    assert_eq!(template[0].rule_type(), "AdminFunctionCalled");

    // Contracts.
    assert_eq!(reloaded.contracts.len(), 2);
    let primary = &reloaded.contracts[0];
    assert_eq!(primary.label, "Primary Escrow");
    assert_eq!(primary.contract_id, CONTRACT_A);
    assert_eq!(primary.network.as_str(), "testnet");
    assert_eq!(
        primary.webhook_url,
        format!("https://hooks.example.com/{CONTRACT_A}")
    );
    assert_eq!(
        primary.webhook_secret.as_ref().map(|s| s.expose_secret()),
        Some(SECRET_CANARY),
        "the env placeholder resolves back to the secret on reload"
    );
    assert_eq!(
        primary.webhook_headers.get("X-Sign").map(String::as_str),
        Some(HEADER_CANARY)
    );
    assert!(primary.webhook_compress);
    assert!(primary.include_xdr_refs);
    assert_eq!(primary.max_alerts_per_cycle, Some(5));
    assert_eq!(primary.alert_cooldown_secs, Some(60));
    assert_eq!(primary.max_alerts_per_minute, Some(30));
    assert_eq!(primary.cursor_alias.as_deref(), Some("Old Label"));
    assert_eq!(primary.webhook_timeout_seconds, Some(45));
    assert_eq!(primary.allow_internal_webhook_urls, Some(true));
    assert_eq!(
        primary.horizon_url.as_deref(),
        Some("https://horizon-mirror.example.com")
    );
    assert_eq!(
        primary
            .tags
            .as_ref()
            .and_then(|t| t.get("team"))
            .map(String::as_str),
        Some("payments")
    );
    assert_eq!(primary.webhook_rule_filter, vec!["AnyTransaction"]);
    assert_eq!(primary.rules.len(), 3);

    let secondary = &reloaded.contracts[1];
    assert_eq!(secondary.label, "Secondary Vault");
    assert!(
        !secondary.enabled,
        "disabled contracts stay disabled after export"
    );
    assert_eq!(secondary.network.as_str(), "mainnet");
    assert_eq!(secondary.rules.len(), 1);
}
