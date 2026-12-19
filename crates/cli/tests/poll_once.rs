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
    assert!(stdout.contains("--poll-once"), "help should list --poll-once:\n{}", stdout);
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
        lower.contains("no webhook") || lower.contains("zero") || lower.contains("no outbound"),
        "help should state the dry-run no-send guarantee:\n{}",
        stdout
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_dry_run_sends_zero_receiver_requests() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let tx_hash = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";

    // Mock Horizon: return a single matching transaction so delivery would fire
    // if dry-run were not honored.
    let horizon = MockServer::start().await;
    let tx_json = serde_json::json!({
        "_links": {},
        "id": tx_hash,
        "paging_token": "1",
        "successful": true,
        "hash": tx_hash,
        "ledger": 1,
        "created_at": "2024-01-01T00:00:00Z",
        "source_account": account,
        "source_account_sequence": "1",
        "fee_account": account,
        "fee_charged": "100",
        "max_fee": "100",
        "operation_count": 1,
        "envelope_xdr": "",
        "result_xdr": "",
        "result_meta_xdr": "",
        "fee_meta_xdr": "",
        "memo_type": "none",
        "signatures": [],
        "valid_after": null,
        "valid_before": null,
        "fee_bump_transaction": null,
        "inner_transaction": null,
        "preconditions": null
    });
    let records = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [tx_json] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account)))
        .respond_with(ResponseTemplate::new(200).set_body_json(records))
        .mount(&horizon)
        .await;

    // Receiver: must observe zero requests in dry-run mode.
    let receiver = MockServer::start().await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_dry_run_zero_sends_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "dry-run-audit"
account = "{account}"

[[notifiers]]
name = "receiver"
type = "webhook"
url = "{receiver}"
"#,
        horizon = horizon.uri(),
        account = account,
        receiver = receiver.uri(),
    );
    fs::write(&config_path, &config).unwrap();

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
}

fn scripted_tx(account: &str, hash: &str, paging_token: &str) -> serde_json::Value {
    serde_json::json!({
        "_links": {},
        "id": hash,
        "paging_token": paging_token,
        "successful": true,
        "hash": hash,
        "ledger": 1,
        "created_at": "2024-01-01T00:00:00Z",
        "source_account": account,
        "source_account_sequence": "1",
        "fee_account": account,
        "fee_charged": "100",
        "max_fee": "100",
        "operation_count": 1,
        "envelope_xdr": "",
        "result_xdr": "",
        "result_meta_xdr": "",
        "fee_meta_xdr": "",
        "memo_type": "none",
        "signatures": [],
        "valid_after": null,
        "valid_before": null,
        "fee_bump_transaction": null,
        "inner_transaction": null,
        "preconditions": null
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_dry_run_text_report_lists_contracts_rules_and_counts() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account_a = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let account_b = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    // Scripted Horizon double: account_a has two transactions, account_b has one.
    let horizon = MockServer::start().await;
    let page_a = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [
            scripted_tx(account_a, "aaaa000000000000000000000000000000000000000000000000000000000001", "1"),
            scripted_tx(account_a, "aaaa000000000000000000000000000000000000000000000000000000000002", "2"),
        ] }
    });
    let page_b = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [
            scripted_tx(account_b, "bbbb000000000000000000000000000000000000000000000000000000000001", "1"),
        ] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_a)))
        .respond_with(ResponseTemplate::new(200).set_body_json(page_a))
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_b)))
        .respond_with(ResponseTemplate::new(200).set_body_json(page_b))
        .mount(&horizon)
        .await;

    let receiver = MockServer::start().await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_dry_run_report_text_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "rule-a"
account = "{account_a}"

[[rules]]
name = "rule-b"
account = "{account_b}"

[[notifiers]]
name = "receiver"
type = "webhook"
url = "{receiver}"
"#,
        horizon = horizon.uri(),
        account_a = account_a,
        account_b = account_b,
        receiver = receiver.uri(),
    );
    fs::write(&config_path, &config).unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once", "--dry-run", "--report", "text"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    assert!(
        output.status.success(),
        "dry-run report should succeed, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("rule-a"), "text report should list rule-a:\n{}", stdout);
    assert!(stdout.contains("rule-b"), "text report should list rule-b:\n{}", stdout);
    assert!(stdout.contains(account_a), "text report should list contract a:\n{}", stdout);
    assert!(stdout.contains(account_b), "text report should list contract b:\n{}", stdout);

    // Per-contract transaction counts and per-rule match counts.
    let line_a = stdout
        .lines()
        .find(|line| line.contains("rule-a"))
        .unwrap_or_else(|| panic!("no line for rule-a in report:\n{}", stdout));
    assert!(
        line_a.contains('2'),
        "rule-a should report 2 matched transactions, got: {}",
        line_a
    );
    let line_b = stdout
        .lines()
        .find(|line| line.contains("rule-b"))
        .unwrap_or_else(|| panic!("no line for rule-b in report:\n{}", stdout));
    assert!(
        line_b.contains('1'),
        "rule-b should report 1 matched transaction, got: {}",
        line_b
    );

    let receiver_requests = receiver.received_requests().await.unwrap_or_default();
    assert!(
        receiver_requests.is_empty(),
        "dry-run report must send zero receiver requests, got {}",
        receiver_requests.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_dry_run_json_report_is_schema_stable() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account_a = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let account_b = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    let horizon = MockServer::start().await;
    let page_a = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [
            scripted_tx(account_a, "aaaa000000000000000000000000000000000000000000000000000000000001", "1"),
            scripted_tx(account_a, "aaaa000000000000000000000000000000000000000000000000000000000002", "2"),
        ] }
    });
    let page_b = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [
            scripted_tx(account_b, "bbbb000000000000000000000000000000000000000000000000000000000001", "1"),
        ] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_a)))
        .respond_with(ResponseTemplate::new(200).set_body_json(page_a))
        .mount(&horizon)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_b)))
        .respond_with(ResponseTemplate::new(200).set_body_json(page_b))
        .mount(&horizon)
        .await;

    let receiver = MockServer::start().await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_dry_run_report_json_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "rule-a"
account = "{account_a}"

[[rules]]
name = "rule-b"
account = "{account_b}"

[[notifiers]]
name = "receiver"
type = "webhook"
url = "{receiver}"
"#,
        horizon = horizon.uri(),
        account_a = account_a,
        account_b = account_b,
        receiver = receiver.uri(),
    );
    fs::write(&config_path, &config).unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once", "--dry-run", "--report", "json"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&config_path);

    assert!(
        output.status.success(),
        "dry-run json report should succeed, stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let report: serde_json::Value = serde_json::from_str(&stdout)
        .unwrap_or_else(|err| panic!("stdout should be valid JSON ({}):\n{}", err, stdout));

    // Documented stable top-level fields.
    assert!(report.get("dry_run").and_then(|v| v.as_bool()).unwrap_or(false), "report.dry_run should be true:\n{}", stdout);
    assert!(report.get("contracts").and_then(|v| v.as_array()).is_some(), "report.contracts should be an array:\n{}", stdout);
    assert!(report.get("failed_contracts").and_then(|v| v.as_u64()).is_some(), "report.failed_contracts should be a number:\n{}", stdout);

    let contracts = report["contracts"].as_array().unwrap();
    assert_eq!(contracts.len(), 2, "expected two contracts in report:\n{}", stdout);

    let find_contract = |name: &str| {
        contracts
            .iter()
            .find(|c| c.get("name").and_then(|v| v.as_str()) == Some(name))
            .unwrap_or_else(|| panic!("contract '{}' missing from report:\n{}", name, stdout))
    };

    let contract_a = find_contract("rule-a");
    assert_eq!(contract_a["account"].as_str(), Some(account_a));
    assert_eq!(contract_a["transactions"].as_u64(), Some(2), "contract a should report 2 transactions:\n{}", stdout);
    assert_eq!(contract_a["failed"].as_bool(), Some(false));
    let rules_a = contract_a["rules"].as_array().expect("contract a rules array");
    assert_eq!(rules_a.len(), 1);
    assert_eq!(rules_a[0]["name"].as_str(), Some("rule-a"));
    assert_eq!(rules_a[0]["matches"].as_u64(), Some(2), "rule-a should report 2 matches:\n{}", stdout);

    let contract_b = find_contract("rule-b");
    assert_eq!(contract_b["account"].as_str(), Some(account_b));
    assert_eq!(contract_b["transactions"].as_u64(), Some(1), "contract b should report 1 transaction:\n{}", stdout);
    assert_eq!(contract_b["failed"].as_bool(), Some(false));
    let rules_b = contract_b["rules"].as_array().expect("contract b rules array");
    assert_eq!(rules_b.len(), 1);
    assert_eq!(rules_b[0]["name"].as_str(), Some("rule-b"));
    assert_eq!(rules_b[0]["matches"].as_u64(), Some(1), "rule-b should report 1 match:\n{}", stdout);

    assert_eq!(report["failed_contracts"].as_u64(), Some(0));

    let receiver_requests = receiver.received_requests().await.unwrap_or_default();
    assert!(
        receiver_requests.is_empty(),
        "dry-run json report must send zero receiver requests, got {}",
        receiver_requests.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_once_dry_run_report_exit_code_stays_keyed_to_failures() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account_ok = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let account_bad = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    let horizon_ok = MockServer::start().await;
    let page_ok = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [
            scripted_tx(account_ok, "cccc000000000000000000000000000000000000000000000000000000000001", "1"),
        ] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_ok)))
        .respond_with(ResponseTemplate::new(200).set_body_json(page_ok))
        .mount(&horizon_ok)
        .await;

    let horizon_bad = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_bad)))
        .respond_with(ResponseTemplate::new(500))
        .mount(&horizon_bad)
        .await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_dry_run_report_partial_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{ok}"

[[rules]]
name = "ok"
account = "{account_ok}"

[[rules]]
name = "bad"
account = "{account_bad}"
test_horizon_base_url = "{bad}"
"#,
        ok = horizon_ok.uri(),
        bad = horizon_bad.uri(),
        account_ok = account_ok,
        account_bad = account_bad,
    );
    fs::write(&config_path, &config).unwrap();

    let output = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once", "--dry-run", "--report", "json"])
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

    let stdout = String::from_utf8_lossy(&output.stdout);
    let report: serde_json::Value = serde_json::from_str(&stdout)
        .unwrap_or_else(|err| panic!("stdout should be valid JSON ({}):\n{}", err, stdout));
    assert_eq!(report["failed_contracts"].as_u64(), Some(1), "report should count one failed contract:\n{}", stdout);

    let contracts = report["contracts"].as_array().unwrap();
    let ok_contract = contracts
        .iter()
        .find(|c| c.get("name").and_then(|v| v.as_str()) == Some("ok"))
        .expect("ok contract present");
    assert_eq!(ok_contract["transactions"].as_u64(), Some(1));
    assert_eq!(ok_contract["failed"].as_bool(), Some(false));

    let bad_contract = contracts
        .iter()
        .find(|c| c.get("name").and_then(|v| v.as_str()) == Some("bad"))
        .expect("bad contract present");
    assert_eq!(bad_contract["failed"].as_bool(), Some(true));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_once_counts_partial_failures() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account_ok = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let account_bad = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    // Healthy Horizon: empty transaction page.
    let horizon_ok = MockServer::start().await;
    let empty_page = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_ok)))
        .respond_with(ResponseTemplate::new(200).set_body_json(empty_page))
        .mount(&horizon_ok)
        .await;

    // Broken Horizon: always 500.
    let horizon_bad = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account_bad)))
        .respond_with(ResponseTemplate::new(500))
        .mount(&horizon_bad)
        .await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_poll_once_partial_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{ok}"

[[rules]]
name = "ok"
account = "{account_ok}"

[[rules]]
name = "bad"
account = "{account_bad}"
test_horizon_base_url = "{bad}"
"#,
        ok = horizon_ok.uri(),
        bad = horizon_bad.uri(),
        account_ok = account_ok,
        account_bad = account_bad,
    );
    fs::write(&config_path, &config).unwrap();

    let cfg = txwatch_core::config::AppConfig::load(&config_path)
        .expect("config should load");
    let failed = txwatch_poller::run_once(cfg, true)
        .await
        .expect("run_once should not error on partial failure");
    let _ = fs::remove_file(&config_path);

    assert_eq!(failed, 1, "exactly one contract should be reported failed");
}

#[test]
fn poll_once_exits_non_zero_on_partial_failure() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account_ok = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let account_bad = "GBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let (ok_uri, bad_uri) = rt.block_on(async {
        let horizon_ok = MockServer::start().await;
        let empty_page = serde_json::json!({
            "_links": {},
            "_embedded": { "records": [] }
        });
        Mock::given(method("GET"))
            .and(path(format!("/accounts/{}/transactions", account_ok)))
            .respond_with(ResponseTemplate::new(200).set_body_json(empty_page))
            .mount(&horizon_ok)
            .await;

        let horizon_bad = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/accounts/{}/transactions", account_bad)))
            .respond_with(ResponseTemplate::new(500))
            .mount(&horizon_bad)
            .await;

        (horizon_ok.uri(), horizon_bad.uri())
    });

    let config_path = env::temp_dir().join(format!(
        "txwatch_poll_once_cli_partial_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{ok}"

[[rules]]
name = "ok"
account = "{account_ok}"

[[rules]]
name = "bad"
account = "{account_bad}"
test_horizon_base_url = "{bad}"
"#,
        ok = ok_uri,
        bad = bad_uri,
        account_ok = account_ok,
        account_bad = account_bad,
    );
    fs::write(&config_path, &config).unwrap();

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_receives_alert_fired_end_to_end() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // Mock Horizon: return a single matching transaction for the account.
    let horizon = MockServer::start().await;
    let account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let tx_hash = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";

    let tx_json = serde_json::json!({
        "_links": {},
        "id": tx_hash,
        "paging_token": "1",
        "successful": true,
        "hash": tx_hash,
        "ledger": 1,
        "created_at": "2024-01-01T00:00:00Z",
        "source_account": account,
        "source_account_sequence": "1",
        "fee_account": account,
        "fee_charged": "100",
        "max_fee": "100",
        "operation_count": 1,
        "envelope_xdr": "",
        "result_xdr": "",
        "result_meta_xdr": "",
        "fee_meta_xdr": "",
        "memo_type": "none",
        "signatures": [],
        "valid_after": null,
        "valid_before": null,
        "fee_bump_transaction": null,
        "inner_transaction": null,
        "preconditions": null
    });

    let records = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [tx_json] }
    });

    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account)))
        .respond_with(ResponseTemplate::new(200).set_body_json(records))
        .mount(&horizon)
        .await;

    // Pick a free port for the SSE server.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let stream_addr = probe.local_addr().unwrap();
    drop(probe);

    // Write a config that points at the mocked Horizon and matches the account.
    let config_path = env::temp_dir().join(format!(
        "txwatch_stream_e2e_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "e2e"
account = "{account}"
"#,
        horizon = horizon.uri(),
        account = account,
    );
    fs::write(&config_path, config).unwrap();

    let mut child = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args([
            "watch",
            "--poll-once",
            "--stream-addr",
            &stream_addr.to_string(),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn txwatch");

    // Connect to the SSE endpoint, retrying until the server is up.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut stream: Option<TcpStream> = None;
    while Instant::now() < deadline {
        match TcpStream::connect(stream_addr) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
    let mut stream = stream.expect("could not connect to SSE server");

    stream
        .write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Read until we see a `data:` line (or timeout).
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let read_deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_data = false;
    while Instant::now() < read_deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&buf);
                if text.contains("data:") {
                    saw_data = true;
                    break;
                }
            }
            Err(_) => break,
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_file(&config_path);

    let text = String::from_utf8_lossy(&buf);
    assert!(
        saw_data,
        "expected SSE client to receive a data: event, got:\n{}",
        text
    );
    assert!(
        text.contains(tx_hash),
        "expected SSE event to reference the fired transaction, got:\n{}",
        text
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ops_addr_serves_metrics_and_stream_on_one_listener() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let horizon = MockServer::start().await;
    let account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let tx_hash = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";

    let tx_json = serde_json::json!({
        "_links": {},
        "id": tx_hash,
        "paging_token": "1",
        "successful": true,
        "hash": tx_hash,
        "ledger": 1,
        "created_at": "2024-01-01T00:00:00Z",
        "source_account": account,
        "source_account_sequence": "1",
        "fee_account": account,
        "fee_charged": "100",
        "max_fee": "100",
        "operation_count": 1,
        "envelope_xdr": "",
        "result_xdr": "",
        "result_meta_xdr": "",
        "fee_meta_xdr": "",
        "memo_type": "none",
        "signatures": [],
        "valid_after": null,
        "valid_before": null,
        "fee_bump_transaction": null,
        "inner_transaction": null,
        "preconditions": null
    });
    let records = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [tx_json] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account)))
        .respond_with(ResponseTemplate::new(200).set_body_json(records))
        .mount(&horizon)
        .await;

    // Pick a free port for the single operational listener.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let ops_addr = probe.local_addr().unwrap();
    drop(probe);

    let config_path = env::temp_dir().join(format!(
        "txwatch_ops_addr_e2e_{}.toml",
        std::process::id()
    ));
    let config = format!(
        r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "ops-e2e"
account = "{account}"
"#,
        horizon = horizon.uri(),
        account = account,
    );
    fs::write(&config_path, config).unwrap();

    let mut child = txwatch_bin()
        .arg("--config")
        .arg(&config_path)
        .args(["watch", "--poll-once", "--ops-addr", &ops_addr.to_string()])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn txwatch");

    // Wait for the single listener to accept connections.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut connected = false;
    while Instant::now() < deadline {
        if TcpStream::connect(ops_addr).is_ok() {
            connected = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(connected, "could not connect to --ops-addr listener");

    // 1. /metrics is served on the same listener.
    let mut metrics_stream = TcpStream::connect(ops_addr).expect("connect for /metrics");
    metrics_stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    metrics_stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut metrics_buf = Vec::new();
    metrics_stream.read_to_end(&mut metrics_buf).unwrap();
    let metrics_text = String::from_utf8_lossy(&metrics_buf);
    assert!(
        metrics_text.starts_with("HTTP/1.1 200"),
        "expected 200 from /metrics, got:\n{}",
        metrics_text
    );

    // 2. /stream is served on the same listener and delivers the fired event.
    let mut stream = TcpStream::connect(ops_addr).expect("connect for /stream");
    stream
        .write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let read_deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_data = false;
    while Instant::now() < read_deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                let text = String::from_utf8_lossy(&buf);
                if text.contains("data:") {
                    saw_data = true;
                    break;
                }
            }
            Err(_) => break,
        }
    }

    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_file(&config_path);

    let text = String::from_utf8_lossy(&buf);
    assert!(
        saw_data,
        "expected SSE client on --ops-addr to receive a data: event, got:\n{}",
        text
    );
    assert!(
        text.contains(tx_hash),
        "expected SSE event to reference the fired transaction, got:\n{}",
        text
    );
}

#[test]
fn watch_help_documents_ops_addr_and_deprecates_legacy_flags() {
    let output = txwatch_bin()
        .args(["watch", "--help"])
        .output()
        .expect("failed to run txwatch");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("--ops-addr"),
        "help should list --ops-addr:\n{}",
        stdout
    );
    let lower = stdout.to_lowercase();
    assert!(
        lower.contains("deprecated"),
        "help should mark legacy metrics/stream flags as deprecated:\n{}",
        stdout
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_with_changed_webhook_url_rebuilds_client_and_delivers_to_new_receiver() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let tx_hash = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";

    let horizon = MockServer::start().await;
    let tx_json = serde_json::json!({
        "_links": {},
        "id": tx_hash,
        "paging_token": "1",
        "successful": true,
        "hash": tx_hash,
        "ledger": 1,
        "created_at": "2024-01-01T00:00:00Z",
        "source_account": account,
        "source_account_sequence": "1",
        "fee_account": account,
        "fee_charged": "100",
        "max_fee": "100",
        "operation_count": 1,
        "envelope_xdr": "",
        "result_xdr": "",
        "result_meta_xdr": "",
        "fee_meta_xdr": "",
        "memo_type": "none",
        "signatures": [],
        "valid_after": null,
        "valid_before": null,
        "fee_bump_transaction": null,
        "inner_transaction": null,
        "preconditions": null
    });
    let records = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [tx_json] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account)))
        .respond_with(ResponseTemplate::new(200).set_body_json(records))
        .mount(&horizon)
        .await;

    let receiver_old = MockServer::start().await;
    let receiver_new = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&receiver_old)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&receiver_new)
        .await;

    let config_path = env::temp_dir().join(format!(
        "txwatch_reload_webhook_url_{}.toml",
        std::process::id()
    ));
    let write_config = |webhook: &str| {
        let config = format!(
            r#"
horizon_url = "{horizon}"
poll_interval_seconds = 1

[[rules]]
name = "reload-url"
account = "{account}"
webhook_url = "{webhook}"
"#,
            horizon = horizon.uri(),
            account = account,
            webhook = webhook,
        );
        fs::write(&config_path, config).unwrap();
    };

    write_config(&format!("{}/old", receiver_old.uri()));

    let cfg = txwatch_core::config::AppConfig::load(&config_path).unwrap();
    let mut state = txwatch_poller::ReloadState::new(cfg);

    // First poll delivers to the original receiver.
    txwatch_poller::run_once_with_reload(&mut state, true)
        .await
        .expect("initial poll should succeed");

    // Reload with a changed webhook URL.
    write_config(&format!("{}/new", receiver_new.uri()));
    let reloaded = txwatch_core::config::AppConfig::load(&config_path).unwrap();
    let rebuilds = state.apply_reload(reloaded);
    assert!(
        rebuilds.iter().any(|label| label == "reload-url"),
        "expected webhook client rebuild for contract 'reload-url', got {:?}",
        rebuilds
    );

    // Second poll must deliver to the new receiver.
    txwatch_poller::run_once_with_reload(&mut state, true)
        .await
        .expect("poll after reload should succeed");

    let _ = fs::remove_file(&config_path);

    receiver_old.verify().await;
    receiver_new.verify().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_with_unchanged_delivery_fields_does_not_rebuild_clients() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let account = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF";
    let horizon = MockServer::start().await;
    let empty_page = serde_json::json!({
        "_links": {},
        "_embedded": { "records": [] }
    });
    Mock::given(method("GET"))
        .and(path(format!("/accounts/{}/transactions", account)))
        .respond_with(ResponseTemplate::new(200).set_body_json(empty_page))
        .mount(&horizon)
        .await;

    let receiver = MockServer::start().await;
    let webhook = format!("{}/hook", receiver.uri());

    let config_path = env::temp_dir().join(format!(
        "txwatch_reload_no_rebuild_{}.toml",
        std::process::id()
    ));
    let write_config = |poll_interval: u64| {
        let config = format!(
            r#"
horizon_url = "{horizon}"
poll_interval_seconds = {poll_interval}

[[rules]]
name = "stable-delivery"
account = "{account}"
webhook_url = "{webhook}"
"#,
            horizon = horizon.uri(),
            account = account,
            webhook = webhook,
            poll_interval = poll_interval,
        );
        fs::write(&config_path, config).unwrap();
    };

    write_config(1);
    let cfg = txwatch_core::config::AppConfig::load(&config_path).unwrap();
    let mut state = txwatch_poller::ReloadState::new(cfg);

    // Reload touching only non-delivery fields (poll interval).
    write_config(2);
    let reloaded = txwatch_core::config::AppConfig::load(&config_path).unwrap();
    let rebuilds = state.apply_reload(reloaded);
    let _ = fs::remove_file(&config_path);

    assert!(
        rebuilds.is_empty(),
        "expected no webhook client rebuilds when delivery fields are unchanged, got {:?}",
        rebuilds
    );
}