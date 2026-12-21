//! Hot-reload integration tests for the config watcher.
//!
//! These tests spin up `spawn_config_watcher` against a config file in a
//! temporary directory, mutate the file mid-watch, and assert that the shared
//! state reflects the expected reload semantics:
//!
//! * a valid reload is applied (contracts added/removed, poll interval changed),
//! * an invalid reload is retained (previous good config kept) and the
//!   `txwatch_config_reload_errors_total` counter is incremented,
//! * rapid bursts of edits are collapsed by the debounce logic.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;
use tokio::time::{sleep, timeout};

// The watcher module lives in the CLI crate. Adjust the path if the crate
// layout differs; these imports assume `txwatch_cli::config` exposes the
// watcher and config types.
use txwatch_cli::config::{
    spawn_config_watcher, Config, ConfigWatcherHandle, ReloadMetrics,
};

/// Generous upper bound for CI timing. The watcher polls on a short interval
/// and debounces bursts; we wait up to this long for state to converge.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(10);

/// Poll interval used by the watcher in tests. Kept small so tests finish
/// quickly while still exercising the debounce window.
const TEST_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Debounce window used by the watcher in tests.
const TEST_DEBOUNCE: Duration = Duration::from_millis(150);

fn temp_config_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("create temp dir")
}

fn write_config(path: &PathBuf, contents: &str) {
    std::fs::write(path, contents).expect("write config.toml");
}

fn base_config_toml(contracts: &[&str], poll_interval_ms: u64) -> String {
    let mut s = String::new();
    s.push_str(&format!("poll_interval_ms = {poll_interval_ms}\n"));
    s.push_str("[[contracts]]\n");
    for (i, c) in contracts.iter().enumerate() {
        s.push_str(&format!("id = \"{c}\"\n"));
        s.push_str(&format!("address = \"0x{:040x}\"\n", i + 1));
        s.push_str("[[contracts.events]]\n");
        s.push_str("name = \"Transfer\"\n");
    }
    s
}

/// Wait until `predicate` returns true, polling the shared state, or fail
/// after `CONVERGE_TIMEOUT`.
async fn wait_for<F>(state: &Arc<RwLock<Config>>, mut predicate: F)
where
    F: FnMut(&Config) -> bool,
{
    let deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    loop {
        {
            let guard = state.read().await;
            if predicate(&guard) {
                return;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            let guard = state.read().await;
            panic!("timed out waiting for config state to converge; current: {guard:?}");
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn valid_reload_is_applied() {
    let dir = temp_config_dir();
    let path = dir.path().join("config.toml");
    write_config(&path, &base_config_toml(&["alpha"], 100));

    let state = Arc::new(RwLock::new(
        Config::load_from_path(&path).expect("initial config loads"),
    ));
    let metrics = Arc::new(ReloadMetrics::default());

    let handle: ConfigWatcherHandle = spawn_config_watcher(
        path.clone(),
        state.clone(),
        metrics.clone(),
        TEST_POLL_INTERVAL,
        TEST_DEBOUNCE,
    );

    // Initial state has one contract.
    wait_for(&state, |c| c.contracts.len() == 1).await;

    // Add a contract and change the poll interval.
    write_config(&path, &base_config_toml(&["alpha", "beta"], 250));

    wait_for(&state, |c| {
        c.contracts.len() == 2 && c.poll_interval_ms == 250
    })
    .await;

    // Remove a contract.
    write_config(&path, &base_config_toml(&["beta"], 250));

    wait_for(&state, |c| {
        c.contracts.len() == 1 && c.contracts[0].id == "beta"
    })
    .await;

    // No reload errors should have been recorded.
    assert_eq!(
        metrics.reload_errors_total(),
        0,
        "valid reloads must not increment the error counter"
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn invalid_reload_is_retained_and_error_counter_incremented() {
    let dir = temp_config_dir();
    let path = dir.path().join("config.toml");
    write_config(&path, &base_config_toml(&["alpha"], 100));

    let state = Arc::new(RwLock::new(
        Config::load_from_path(&path).expect("initial config loads"),
    ));
    let metrics = Arc::new(ReloadMetrics::default());

    let handle = spawn_config_watcher(
        path.clone(),
        state.clone(),
        metrics.clone(),
        TEST_POLL_INTERVAL,
        TEST_DEBOUNCE,
    );

    wait_for(&state, |c| c.contracts.len() == 1).await;

    // Write invalid TOML.
    write_config(&path, "this is not valid toml = = =");

    // The error counter must increment.
    let deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    loop {
        if metrics.reload_errors_total() >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for reload error counter; got {}",
                metrics.reload_errors_total()
            );
        }
        sleep(Duration::from_millis(20)).await;
    }

    // The previous good config must be retained.
    {
        let guard = state.read().await;
        assert_eq!(
            guard.contracts.len(),
            1,
            "invalid reload must retain previous config"
        );
        assert_eq!(guard.contracts[0].id, "alpha");
        assert_eq!(guard.poll_interval_ms, 100);
    }

    // A subsequent valid reload should still be applied.
    write_config(&path, &base_config_toml(&["alpha", "gamma"], 100));
    wait_for(&state, |c| c.contracts.len() == 2).await;

    handle.shutdown().await;
}

#[tokio::test]
async fn debounce_collapses_burst_of_edits() {
    let dir = temp_config_dir();
    let path = dir.path().join("config.toml");
    write_config(&path, &base_config_toml(&["alpha"], 100));

    let state = Arc::new(RwLock::new(
        Config::load_from_path(&path).expect("initial config loads"),
    ));
    let metrics = Arc::new(ReloadMetrics::default());

    let handle = spawn_config_watcher(
        path.clone(),
        state.clone(),
        metrics.clone(),
        TEST_POLL_INTERVAL,
        TEST_DEBOUNCE,
    );

    wait_for(&state, |c| c.contracts.len() == 1).await;

    // Fire a rapid burst of edits well within the debounce window.
    for i in 0..10 {
        let contracts: Vec<String> = (0..=i).map(|n| format!("c{n}")).collect();
        let refs: Vec<&str> = contracts.iter().map(|s| s.as_str()).collect();
        write_config(&path, &base_config_toml(&refs, 100));
        sleep(Duration::from_millis(5)).await;
    }

    // The final edit has 10 contracts; debounce should collapse the burst so
    // the watcher converges to the final state without applying every
    // intermediate edit.
    wait_for(&state, |c| c.contracts.len() == 10).await;

    // Give the watcher a moment to settle, then assert the reload count is
    // far below the number of edits (debounce collapsed the burst).
    sleep(TEST_DEBOUNCE * 2).await;
    let reloads = metrics.successful_reloads_total();
    assert!(
        reloads < 10,
        "debounce should collapse burst of 10 edits, but saw {reloads} reloads"
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn watcher_shutdown_is_clean() {
    let dir = temp_config_dir();
    let path = dir.path().join("config.toml");
    write_config(&path, &base_config_toml(&["alpha"], 100));

    let state = Arc::new(RwLock::new(
        Config::load_from_path(&path).expect("initial config loads"),
    ));
    let metrics = Arc::new(ReloadMetrics::default());

    let handle = spawn_config_watcher(
        path.clone(),
        state.clone(),
        metrics.clone(),
        TEST_POLL_INTERVAL,
        TEST_DEBOUNCE,
    );

    wait_for(&state, |c| c.contracts.len() == 1).await;

    // Shutdown should complete promptly.
    timeout(Duration::from_secs(5), handle.shutdown())
        .await
        .expect("watcher shutdown timed out");
}