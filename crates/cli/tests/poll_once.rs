use std::{env, fs, process::Command};

fn txwatch_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_txwatch"))
}

#[test]
fn watch_help_documents_poll_once_flag() {
    let output = txwatch_bin()
        .args(["watch", "--help"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("--poll-once"),
        "help should list --poll-once:\n{}",
        stdout
    );
}

#[test]
fn watch_help_documents_dry_run_guarantee() {
    let output = txwatch_bin()
        .args(["watch", "--help"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lower = stdout.to_lowercase();
    assert!(
        lower.contains("dry-run") || lower.contains("dry_run"),
        "help should document --dry-run:\n{}",
        stdout
    );
    assert!(
        lower.contains("no outbound") || lower.contains("prohibited"),
        "help should state the dry-run no-send guarantee:\n{}",
        stdout
    );
}

/// Common TOML body for poll-once configs; `horizon_a`/`horizon_b` are
/// per-contract Horizon overrides (wiremock URIs) and `webhook` the receiver.
fn config_toml(horizon_a: &str, horizon_b: Option<&str>, webhook: &str) -> String {
    let mut config = format!(
        r#"
poll_interval_seconds = 1
allow_internal_webhook_urls = true

[[contracts]]
label       = "Alpha"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "{webhook}"
horizon_url = "{horizon_a}"

  [[contracts.rules]]
  type = "AnyTransaction"
"#
    );
    if let Some(horizon_b) = horizon_b {
        config.push_str(&format!(
            r#"
[[contracts]]
label       = "Beta"
contract_id = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
network     = "mainnet"
webhook_url = "{webhook}"
horizon_url = "{horizon_b}"

  [[contracts.rules]]
  type = "AnyTransaction"
"#
        ));
    }
    config
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_dry_run_sends_zero_receiver_requests() {
    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // Mock Horizon: one transactions page so delivery would fire if dry-run
    // were not honored, then empty pages.
    let horizon = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash":         "deadbeef",
                    "created_at":   "2026-12-21T12:00:00Z",
                    "successful":   true,
                    "paging_token": "1",
                    "fee_charged":  "100",
                    "envelope_xdr": null,
                    "result_xdr":   null
                }]
            }
        })))
        .up_to_n_times(1)
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon)
        .await;

    // Receiver: must observe zero requests in dry-run mode.
    let receiver = MockServer::start().await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_dry_run_zero_sends_{}.toml",
        std::process::id()
    ));
    fs::write(
        &config_path,
        config_toml(&horizon.uri(), None, &format!("{}/hook", receiver.uri())),
    )
    .unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once", "--dry-run"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    assert!(
        output.status.success(),
        "dry-run poll-once should succeed, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let receiver_requests = receiver.received_requests().await.unwrap_or_default();
    assert!(
        receiver_requests.is_empty(),
        "dry-run must send zero receiver requests, got {} request(s)",
        receiver_requests.len()
    );

    let horizon_requests = horizon.received_requests().await.unwrap_or_default();
    assert!(
        !horizon_requests.is_empty(),
        "dry-run must still perform Horizon reads"
    );
    assert!(
        horizon_requests.iter().any(|r| r.method.as_str() == "GET"),
        "dry-run must issue GET reads against Horizon"
    );
}

#[test]
fn poll_once_still_validates_config_and_exits_one_when_invalid() {
    let path = env::temp_dir().join("txwatch_poll_once_invalid_config.toml");
    fs::write(&path, "poll_interval_seconds = 1\n").unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&path)
        .args(["watch", "--poll-once"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&path);

    assert_eq!(output.status.code(), Some(1));
}

/// Poll-once over a healthy contract exits zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_exits_zero_when_all_contracts_succeed() {
    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let horizon = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon)
        .await;

    let receiver = MockServer::start().await;
    let config_path =
        env::temp_dir().join(format!("txwatch_poll_once_ok_{}.toml", std::process::id()));
    fs::write(
        &config_path,
        config_toml(&horizon.uri(), None, &format!("{}/hook", receiver.uri())),
    )
    .unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    assert_eq!(
        output.status.code(),
        Some(0),
        "healthy poll-once should exit zero, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Poll-once reports partial failure with a non-zero exit and a count in stderr.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_exits_non_zero_on_partial_failure() {
    use wiremock::matchers::{method, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let horizon_ok = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon_ok)
        .await;

    let horizon_bad = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&horizon_bad)
        .await;

    let receiver = MockServer::start().await;
    let config_path = env::temp_dir().join(format!(
        "txwatch_poll_once_cli_partial_{}.toml",
        std::process::id()
    ));
    fs::write(
        &config_path,
        config_toml(
            &horizon_ok.uri(),
            Some(&horizon_bad.uri()),
            &format!("{}/hook", receiver.uri()),
        ),
    )
    .unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    let code = output.status.code();
    assert!(
        code.is_some() && code != Some(0),
        "expected non-zero exit on partial failure, got {:?}\nstderr:\n{}",
        code,
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("1 contract poll(s) failed"),
        "stderr should mention the failed contract count, got:\n{}",
        stderr
    );
}

/// Poll-once delivers a webhook for a matching transaction and persists the cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_delivers_webhook_and_persists_cursor() {
    use wiremock::matchers::{method, path, path_regex};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let horizon = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": {
                "records": [{
                    "hash":         "poll_tx",
                    "created_at":   "2026-12-21T12:00:00Z",
                    "successful":   true,
                    "paging_token": "777",
                    "fee_charged":  "100",
                    "envelope_xdr": null,
                    "result_xdr":   null
                }]
            }
        })))
        .up_to_n_times(1)
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/accounts/.*/transactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path_regex("/transactions/.*/operations"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "_embedded": { "records": [] }
        })))
        .mount(&horizon)
        .await;

    let receiver = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver)
        .await;

    let cursor_path = env::temp_dir().join(format!(
        "txwatch_poll_once_cursor_{}.json",
        std::process::id()
    ));
    let config_path =
        env::temp_dir().join(format!("txwatch_poll_once_e2e_{}.toml", std::process::id()));
    fs::write(
        &config_path,
        format!(
            "{}\ncursor_file = {:?}\n",
            config_toml(&horizon.uri(), None, &format!("{}/hook", receiver.uri())),
            cursor_path.to_string_lossy().to_string()
        ),
    )
    .unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    assert_eq!(
        output.status.code(),
        Some(0),
        "expected exit code 0, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1, "expected exactly one webhook delivery");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["rule_type"].as_str(), Some("AnyTransaction"));
    assert_eq!(
        body["result_code"],
        serde_json::json!(null),
        "#703: result_code is always present (nullable) in payloads"
    );

    let raw = fs::read_to_string(&cursor_path).expect("cursor file persisted");
    let map: std::collections::HashMap<String, String> = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        map.get("CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
            .map(String::as_str),
        Some("777"),
        "cursor must advance to the processed paging token"
    );
    let _ = fs::remove_file(&cursor_path);
}
