/// Integration tests for config validation logic.
/// Extracted from lib.rs as part of issue #723.
mod common;

use txwatch_config::{AlertRule, AppConfig, Network, WatchedContract};
use std::collections::HashMap;

#[test]
fn valid_config_passes() {
    let mut c = common::valid_contract();
    assert!(c.validate().is_ok());
}

#[test]
fn rejects_zero_max_alerts_per_cycle_on_contract() {
    let mut c = common::valid_contract();
    c.max_alerts_per_cycle = Some(0);
    let err = c.validate().unwrap_err();
    assert!(err.to_string().contains("max_alerts_per_cycle must be >= 1"), "got: {}", err);
}

#[test]
fn rejects_zero_global_max_alerts_per_cycle() {
    let mut cfg = common::config_with(vec![common::valid_contract()]);
    cfg.max_alerts_per_cycle = Some(0);
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("max_alerts_per_cycle must be >= 1"), "got: {}", err);
}

#[test]
fn rejects_zero_per_contract_webhook_timeout_seconds() {
    let mut c = common::valid_contract();
    c.webhook_timeout_seconds = Some(0);
    let err = c.validate().unwrap_err();
    assert!(err.to_string().contains("webhook_timeout_seconds must be >= 1"), "got: {}", err);
}

#[test]
fn rejects_zero_max_alerts_per_minute() {
    let mut c = common::valid_contract();
    c.max_alerts_per_minute = Some(0);
    let err = c.validate().unwrap_err();
    assert!(
        err.to_string().contains("max_alerts_per_minute must be >= 1"),
        "got: {}",
        err
    );
}

#[test]
fn rejects_zero_alert_cooldown_secs() {
    let mut contract = common::valid_contract();
    contract.alert_cooldown_secs = Some(0);
    let err = contract.validate().unwrap_err();
    assert!(
        err.to_string().contains("alert_cooldown_secs must be >= 1"),
        "got: {err}"
    );
}

#[test]
fn appconfig_validate_rejects_empty_contracts() {
    let mut cfg = AppConfig {
        http_user_agent: None,
        poll_interval_seconds: 10,
        contracts: vec![],
        http_pool_max_idle_per_host: None,
        http_tcp_keepalive_secs: None,
        http_connection_verbose: None,
        cursor_file: None,
        max_alerts_per_cycle: None,
        webhook_timeout_seconds: None,
        allow_internal_webhook_urls: None,
        horizon_startup_check: false,
    };
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("at least one"),
        "error should mention 'at least one', got: {}",
        err
    );
}

#[test]
fn rejects_poll_interval_too_low() {
    for val in 0u64..5 {
        let mut cfg = AppConfig {
            poll_interval_seconds: val,
            contracts: vec![],
            cursor_file: None,
            http_pool_max_idle_per_host: None,
            http_tcp_keepalive_secs: None,
            http_connection_verbose: None,
            max_alerts_per_cycle: None,
            http_user_agent: None,
            webhook_timeout_seconds: None,
            allow_internal_webhook_urls: None,
            horizon_startup_check: false,
        };
        let err = cfg.validate().unwrap_err();
        assert!(
            err.to_string().contains("poll_interval_seconds must be >= 5"),
            "val={} should be rejected: {}", val, err
        );
    }
}
