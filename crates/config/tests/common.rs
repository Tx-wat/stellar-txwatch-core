/// Shared test utilities and fixtures for config crate integration tests.
use txwatch_config::{AlertRule, AppConfig, Network, WatchedContract};
use std::collections::HashMap;

pub fn valid_contract() -> WatchedContract {
    WatchedContract {
        label: "Test".into(),
        contract_id: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        network: Network::Testnet,
        rules: vec![AlertRule::AnyTransaction { name: None }],
        webhook_url: "https://example.com/hook".into(),
        webhook_secret: None,
        webhook_headers: Default::default(),
        max_alerts_per_minute: None,
        cursor_alias: None,
        test_horizon_base_url: None,
        horizon_url: None,
        max_alerts_per_cycle: None,
        alert_cooldown_secs: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        tags: None,
        tls: None,
        webhook_tls_cert_pem: None,
        webhook_rule_filter: Vec::new(),
        webhook_compress: false,
        enabled: true,
    }
}

pub fn config_with(contracts: Vec<WatchedContract>) -> AppConfig {
    AppConfig {
        http_user_agent: None,
        poll_interval_seconds: 10,
        contracts,
        cursor_file: None,
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        horizon_startup_check: false,
        max_alerts_per_cycle: None,
    }
}

pub fn fixture_path(name: &str) -> String {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../notifier/tests/fixtures")
        .join(name)
        .to_string_lossy()
        .into_owned()
}
