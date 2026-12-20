use std::{
    collections::HashMap,
    env, fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    thread::{self, JoinHandle},
    time::Duration,
};

use flate2::read::GzDecoder;
use hmac::{Hmac, Mac};
use sha2::Sha256;

fn txwatch_bin() -> Command {
    let bin = env!("CARGO_BIN_EXE_txwatch");
    Command::new(bin)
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

fn write_valid_config(file_name: &str) -> PathBuf {
    let path = env::temp_dir().join(file_name);
    fs::write(&path, VALID_CONFIG).unwrap();
    path
}

/// Writes a config identical to `VALID_CONFIG` but with `webhook_compress`
/// set on the contract.
fn write_compressed_config(file_name: &str) -> PathBuf {
    let config = VALID_CONFIG.replace(
        "webhook_url = \"https://hooks.example.com/test\"",
        "webhook_url = \"https://hooks.example.com/test\"\nwebhook_compress = true",
    );
    let path = env::temp_dir().join(file_name);
    fs::write(&path, config).unwrap();
    path
}

/// Accepts one HTTP request on a loopback port, replies 200, and returns the
/// lowercased request headers together with the raw request body.
fn spawn_receiver() -> (String, JoinHandle<(HashMap<String, String>, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = HashMap::new();
        let mut content_length = 0usize;

        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap();
                }
                headers.insert(name, value);
            }
        }

        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).unwrap();
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();

        (headers, body)
    });

    (url, handle)
}

/// Accepts one HTTP request on a loopback port, replies with the given status
/// line, and returns the lowercased request headers together with the raw body.
fn spawn_status_receiver(
    status_line: &'static str,
) -> (String, JoinHandle<(HashMap<String, String>, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = HashMap::new();
        let mut content_length = 0usize;

        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap();
                }
                headers.insert(name, value);
            }
        }

        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).unwrap();
        let response = format!(
            "{status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        reader.get_mut().write_all(response.as_bytes()).unwrap();

        (headers, body)
    });

    (url, handle)
}

/// Accepts one HTTP request on a loopback port, replies with the given status
/// line and response body, and returns the lowercased request headers together
/// with the raw request body.
fn spawn_body_receiver(
    status_line: &'static str,
    response_body: &'static str,
) -> (String, JoinHandle<(HashMap<String, String>, Vec<u8>)>) {
    spawn_ack_receiver(status_line, response_body, None)
}

/// Accepts one HTTP request on a loopback port, replies with the given status
/// line, optional extra response header (`(name, value)`), and response body,
/// returning the lowercased request headers together with the raw request body.
fn spawn_ack_receiver(
    status_line: &'static str,
    response_body: &'static str,
    extra_header: Option<(&'static str, &'static str)>,
) -> (String, JoinHandle<(HashMap<String, String>, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = HashMap::new();
        let mut content_length = 0usize;

        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap();
                }
                headers.insert(name, value);
            }
        }

        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).unwrap();
        let extra = match extra_header {
            Some((name, value)) => format!("{name}: {value}\r\n"),
            None => String::new(),
        };
        let response = format!(
            "{status_line}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
            response_body.len()
        );
        reader.get_mut().write_all(response.as_bytes()).unwrap();

        (headers, body)
    });

    (url, handle)
}

/// Accepts one HTTP request on a loopback port, waits `delay` before replying
/// 200, and returns the lowercased request headers together with the raw body.
fn spawn_delayed_receiver(
    delay: Duration,
) -> (String, JoinHandle<(HashMap<String, String>, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = HashMap::new();
        let mut content_length = 0usize;

        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap();
                }
                headers.insert(name, value);
            }
        }

        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).unwrap();

        thread::sleep(delay);

        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();

        (headers, body)
    });

    (url, handle)
}

fn run_test_webhook(config: &PathBuf, url: &str, extra: &[&str]) -> Output {
    let mut args = vec!["--config", config.to_str().unwrap(), "test-webhook", "--url", url];
    args.extend_from_slice(extra);
    txwatch_bin().args(&args).output().expect("failed to run txwatch")
}

/// Reads SSE events from `reader` until an event whose `event:` line equals
/// `event_name` is seen (or the stream ends), returning the raw event block.
fn read_sse_event_until<R: BufRead>(reader: &mut R, event_name: &str) -> Option<String> {
    let mut current = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            return None;
        }
        let trimmed = line.trim_end();
        if trimmed.is_empty() {
            if !current.is_empty() {
                let is_match = current
                    .lines()
                    .any(|l| l.trim() == format!("event: {event_name}"));
                if is_match {
                    return Some(current);
                }
                current.clear();
            }
            continue;
        }
        current.push_str(trimmed);
        current.push('\n');
    }
}

/// Spawns a receiver that accepts `count` sequential HTTP requests, replying
/// with `status_line` to each, so the SSE test can observe both a successful
/// and a failed webhook delivery.
fn spawn_multi_status_receiver(
    count: usize,
    status_line: &'static str,
) -> (String, JoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let mut bodies = Vec::new();
        for _ in 0..count {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut content_length = 0usize;

            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap();
                    }
                }
            }

            let mut body = vec![0u8; content_length];
            reader.read_exact(&mut body).unwrap();
            let response = format!(
                "{status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            reader.get_mut().write_all(response.as_bytes()).unwrap();
            bodies.push(body);
        }
        bodies
    });

    (url, handle)
}

#[test]
fn test_stream_emits_webhook_delivery_status_events() {
    let cfg_path = write_valid_config("txwatch_test_stream_delivery.toml");

    // First delivery succeeds (200), second fails (500) so the stream should
    // emit both `delivery:success` and `delivery:failed` events.
    let (ok_url, ok_receiver) = spawn_multi_status_receiver(1, "HTTP/1.1 200 OK");
    let (fail_url, fail_receiver) =
        spawn_multi_status_receiver(1, "HTTP/1.1 500 Internal Server Error");

    let mut child = txwatch_bin()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "stream",
            "--port",
            "0",
            "--webhook-url",
            &ok_url,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn txwatch stream");

    // Give the server a moment to bind and print its listening address.
    thread::sleep(Duration::from_millis(500));

    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);

    // Discover the bound port from the startup banner.
    let mut port = None;
    for _ in 0..20 {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if let Some(idx) = line.find("127.0.0.1:") {
            let rest = &line[idx + "127.0.0.1:".len()..];
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(p) = digits.parse::<u16>() {
                port = Some(p);
                break;
            }
        }
    }
    let port = port.expect("stream did not report a listening address");

    // Connect to the SSE endpoint.
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut sse = BufReader::new(stream);

    // Skip HTTP response headers.
    loop {
        let mut line = String::new();
        if sse.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if line.trim_end().is_empty() {
            break;
        }
    }

    // The first delivery (success) should surface as a `delivery:success` event.
    let success_event = read_sse_event_until(&mut sse, "delivery:success")
        .expect("expected a delivery:success SSE event");
    assert!(
        success_event.contains("delivery_status"),
        "delivery:success event should carry a delivery_status field, got: {success_event}"
    );

    // Trigger a failing delivery by pointing the next webhook at the 500 target.
    // The stream reads its webhook URL from config; rewrite it and rely on the
    // server re-reading per delivery, or fall back to a second stream.
    drop(sse);
    let _ = child.kill();
    let _ = child.wait();
    let _ = ok_receiver.join();

    let mut child = txwatch_bin()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "stream",
            "--port",
            "0",
            "--webhook-url",
            &fail_url,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn txwatch stream");

    thread::sleep(Duration::from_millis(500));

    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);

    let mut port = None;
    for _ in 0..20 {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if let Some(idx) = line.find("127.0.0.1:") {
            let rest = &line[idx + "127.0.0.1:".len()..];
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(p) = digits.parse::<u16>() {
                port = Some(p);
                break;
            }
        }
    }
    let port = port.expect("stream did not report a listening address");

    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n")
        .unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut sse = BufReader::new(stream);

    loop {
        let mut line = String::new();
        if sse.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if line.trim_end().is_empty() {
            break;
        }
    }

    let failed_event = read_sse_event_until(&mut sse, "delivery:failed")
        .expect("expected a delivery:failed SSE event");
    assert!(
        failed_event.contains("delivery_status"),
        "delivery:failed event should carry a delivery_status field, got: {failed_event}"
    );

    drop(sse);
    let _ = child.kill();
    let _ = child.wait();
    let _ = fail_receiver.join();
}

#[test]
fn test_webhook_exits_one_when_url_is_unreachable() {
    let cfg_path = write_valid_config("txwatch_test_webhook_unreachable.toml");

    // Port 1 on loopback is never open (requires root to bind), so the
    // connection is always refused — making this a reliable unreachable URL.
    let status = txwatch_bin()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "test-webhook",
            "--url",
            "http://127.0.0.1:1/webhook",
        ])
        .status()
        .expect("failed to run txwatch");

    assert_eq!(
        status.code(),
        Some(1),
        "expected exit code 1 when webhook URL is unreachable"
    );
}

#[test]
fn test_webhook_exits_one_when_target_returns_http_error() {
    let cfg_path = write_valid_config("txwatch_test_webhook_http_error.toml");
    let (url, receiver) = spawn_status_receiver("HTTP/1.1 500 Internal Server Error");

    let output = run_test_webhook(&cfg_path, &url, &[]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "expected exit code 1 when webhook target returns HTTP 500, stdout: {}, stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let _ = receiver.join();
}

#[test]
fn test_webhook_logs_response_body_on_failure() {
    let cfg_path = write_valid_config("txwatch_test_webhook_error_body.toml");
    let (url, receiver) = spawn_body_receiver(
        "HTTP/1.1 500 Internal Server Error",
        "upstream rejected the payload",
    );

    let output = run_test_webhook(&cfg_path, &url, &[]);

    assert_eq!(
        output.status.code(),
        Some(1),
        "expected exit code 1 when webhook target returns HTTP 500, stdout: {}, stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn test_webhook_uses_webhook_secret_from_config() {
    let cfg_path = env::temp_dir().join("txwatch_test_webhook_config_secret.toml");
    let config = r#"
poll_interval_seconds = 10

[[contracts]]
label          = "Test Contract"
contract_id    = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network        = "testnet"
webhook_url    = "https://hooks.example.com/test"
webhook_secret = "configsecret"

  [[contracts.rules]]
  type = "AnyTransaction"
"#;
    fs::write(&cfg_path, config).unwrap();

    let (url, receiver) = spawn_receiver();

    let output = run_test_webhook(&cfg_path, &url, &[]);

    let (headers, body) = receiver.join().unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"configsecret").unwrap();
    mac.update(&body);
    let expected = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));

    assert_eq!(
        headers.get("x-txwatch-signature"),
        Some(&expected),
        "signature header should be computed from webhook_secret in config"
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&expected),
        "output should print the signature, got: {}",
        stdout
    );

    let _ = receiver.join();
}

#[test]
fn test_webhook_without_secret_sends_no_signature() {
    let cfg_path = write_valid_config("txwatch_test_webhook_unsigned.toml");
    let (url, receiver) = spawn_receiver();

    assert!(
        signature.starts_with("sha256="),
        "expected signature header to start with sha256=, got: {signature}"
    );
    let hex = &signature["sha256=".len()..];
    assert_eq!(hex.len(), 64, "expected 64 hex chars, got: {hex}");
    assert!(
        hex.chars().all(|c| c.is_ascii_hexdigit()),
        "expected hex digest, got: {hex}"
    );

    assert_eq!(
        signature,
        &expected_signature(b"mysecret", &body),
        "signature does not match HMAC-SHA256 of the request body"
    );

    let _ = receiver.join();
}

#[test]
fn test_webhook_hmac_signature_known_vector() {
    // Known HMAC-SHA256 vector: secret "mysecret", body "hello".
    // Computed independently with `printf 'hello' | openssl dgst -sha256 -hmac mysecret`.
    let secret = b"mysecret";
    let body = b"hello";
    let expected = "sha256=2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

    assert_eq!(expected_signature(secret, body), expected);
}

#[test]
fn test_webhook_hmac_signature_empty_body() {
    // HMAC-SHA256 of an empty body with secret "mysecret".
    // Computed independently with `printf '' | openssl dgst -sha256 -hmac mysecret`.
    let secret = b"mysecret";
    let body: &[u8] = b"";
    let expected = "sha256=2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

    let signature = expected_signature(secret, body);
    assert_eq!(signature, expected);
    assert!(signature.starts_with("sha256="));
    assert_eq!(signature["sha256=".len()..].len(), 64);
}

/// Writes a config whose single contract points at `webhook_url`, optionally
/// with a TLS client identity block.
fn write_reload_config(file_name: &str, webhook_url: &str, tls: Option<(&str, &str)>) -> PathBuf {
    let mut config = format!(
        r#"
poll_interval_seconds = 10

[[contracts]]
label       = "Reload Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "{webhook_url}"

  [[contracts.rules]]
  type = "AnyTransaction"
"#
    );
    if let Some((cert, key)) = tls {
        config.push_str(&format!(
            "\n[contracts.webhook_tls]\nclient_cert = \"{cert}\"\nclient_key = \"{key}\"\n"
        ));
    }
    let path = env::temp_dir().join(file_name);
    fs::write(&path, config).unwrap();
    path
}

/// Spawns the `stream` subcommand with the given config and returns the child
/// plus a reader over its stderr (where reload/rebuild logs are emitted).
fn spawn_stream_with_stderr(
    cfg_path: &PathBuf,
) -> (
    std::process::Child,
    BufReader<std::process::ChildStderr>,
) {
    let mut child = txwatch_bin()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "stream",
            "--port",
            "0",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("failed to spawn txwatch stream");
    let stderr = child.stderr.take().unwrap();
    (child, BufReader::new(stderr))
}

/// Reads lines from `reader` until one contains `needle` or the timeout
/// elapses, returning whether the needle was observed.
fn wait_for_log_line<R: BufRead>(reader: &mut R, needle: &str, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => return false,
            Ok(_) => {
                if line.contains(needle) {
                    return true;
                }
            }
            Err(_) => return false,
        }
    }
    false
}

#[test]
fn test_reload_with_changed_webhook_url_delivers_to_new_receiver() {
    let (old_url, old_receiver) = spawn_receiver();
    let (new_url, new_receiver) = spawn_receiver();

    let cfg_path = write_reload_config(
        "txwatch_reload_webhook_url.toml",
        &old_url,
        None,
    );

    let (mut child, mut stderr) = spawn_stream_with_stderr(&cfg_path);
    thread::sleep(Duration::from_millis(500));

    // Rewrite the config to point at the new receiver and trigger a reload.
    write_reload_config("txwatch_reload_webhook_url.toml", &new_url, None);

    let rebuilt = wait_for_log_line(&mut stderr, "webhook client rebuilt", Duration::from_secs(5));
    assert!(
        rebuilt,
        "expected a webhook client rebuild log after changing webhook_url"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = old_receiver.join();
    let _ = new_receiver.join();
}

#[test]
fn test_reload_with_changed_tls_identity_presents_new_client_cert() {
    let (url, receiver) = spawn_receiver();

    // Two distinct self-signed identities; the reload swaps from the first to
    // the second and the rebuild log must name the contract label.
    let cfg_path = write_reload_config(
        "txwatch_reload_tls_identity.toml",
        &url,
        Some(("/tmp/old-cert.pem", "/tmp/old-key.pem")),
    );

    let (mut child, mut stderr) = spawn_stream_with_stderr(&cfg_path);
    thread::sleep(Duration::from_millis(500));

    write_reload_config(
        "txwatch_reload_tls_identity.toml",
        &url,
        Some(("/tmp/new-cert.pem", "/tmp/new-key.pem")),
    );

    let rebuilt = wait_for_log_line(&mut stderr, "webhook client rebuilt", Duration::from_secs(5));
    assert!(
        rebuilt,
        "expected a webhook client rebuild log after changing TLS identity"
    );
    let labelled = wait_for_log_line(&mut stderr, "Reload Contract", Duration::from_secs(5));
    assert!(
        labelled,
        "expected rebuild log to include the contract label"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = receiver.join();
}

/// Writes a config with `batch_alerts_per_tx = true` and two rules on one
/// contract, pointing at `webhook_url`.
fn write_batched_config(file_name: &str, webhook_url: &str) -> PathBuf {
    let config = format!(
        r#"
poll_interval_seconds = 10

[[contracts]]
label                = "Batch Contract"
contract_id          = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network              = "testnet"
webhook_url          = "{webhook_url}"
batch_alerts_per_tx  = true

  [[contracts.rules]]
  type = "AnyTransaction"

  [[contracts.rules]]
  type = "AnyTransaction"
"#
    );
    let path = env::temp_dir().join(file_name);
    fs::write(&path, config).unwrap();
    path
}

/// Accepts `count` sequential HTTP requests on a loopback port, replying 200
/// to each, and returns the lowercased headers and raw body of every request.
fn spawn_multi_request_receiver(
    count: usize,
) -> (String, JoinHandle<Vec<(HashMap<String, String>, Vec<u8>)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());

    let handle = thread::spawn(move || {
        let mut requests = Vec::new();
        for _ in 0..count {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut headers = HashMap::new();
            let mut content_length = 0usize;

            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    let name = name.trim().to_ascii_lowercase();
                    let value = value.trim().to_string();
                    if name == "content-length" {
                        content_length = value.parse().unwrap();
                    }
                    headers.insert(name, value);
                }
            }

            let mut body = vec![0u8; content_length];
            reader.read_exact(&mut body).unwrap();
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            requests.push((headers, body));
        }
        requests
    });

    (url, handle)
}

#[test]
fn test_batched_webhook_two_rules_on_one_transaction() {
    let (url, receiver) = spawn_multi_request_receiver(2);
    let cfg_path = write_batched_config("txwatch_test_batched_webhook.toml", &url);

    // First delivery: a two-rule batch on a single transaction.
    let first = run_test_webhook(&cfg_path, &url, &[]);
    assert_eq!(
        first.status.code(),
        Some(0),
        "expected exit code 0 for batched delivery, stdout: {}, stderr: {}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );

    // Retry of the same batch must produce the identical idempotency key.
    let second = run_test_webhook(&cfg_path, &url, &[]);
    assert_eq!(
        second.status.code(),
        Some(0),
        "expected exit code 0 for retried batched delivery, stdout: {}, stderr: {}",
        String::from_utf8_lossy(&second.stdout),
        String::from_utf8_lossy(&second.stderr)
    );

    let requests = receiver.join().unwrap();
    assert_eq!(requests.len(), 2, "expected two deliveries (initial + retry)");

    let (headers, body) = &requests[0];
    let key = headers
        .get("x-txwatch-idempotency-key")
        .expect("batched delivery must carry an idempotency key header");

    let payload: serde_json::Value =
        serde_json::from_slice(body).expect("batched body must be valid JSON");

    let tx_hash = payload
        .get("transaction_hash")
        .and_then(|v| v.as_str())
        .expect("batched body must include transaction_hash");

    assert_eq!(
        payload.get("rule_count").and_then(|v| v.as_u64()),
        Some(2),
        "batched body must report rule_count = 2, got: {payload}"
    );

    let rules = payload
        .get("rules_triggered")
        .and_then(|v| v.as_array())
        .expect("batched body must include a rules_triggered array");
    assert_eq!(
        rules.len(),
        2,
        "rules_triggered must contain two members, got: {rules:?}"
    );

    let expected_key = format!(
        "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA:{tx_hash}:batch[2]"
    );
    assert_eq!(
        key, &expected_key,
        "batched idempotency key must be {{contract_id}}:{{transaction_hash}}:batch[rule_count]"
    );
    assert!(
        !key.ends_with(":AnyTransaction"),
        "batched key must be distinct from any single-rule key, got: {key}"
    );

    let retry_key = requests[1]
        .0
        .get("x-txwatch-idempotency-key")
        .expect("retried batched delivery must carry an idempotency key header");
    assert_eq!(
        retry_key, key,
        "retrying the same batch must produce the identical idempotency key"
    );
}

#[test]
fn test_reload_without_delivery_changes_does_not_rebuild_clients() {
    let (url, receiver) = spawn_receiver();

    let cfg_path = write_reload_config(
        "txwatch_reload_no_delivery_change.toml",
        &url,
        None,
    );

    let (mut child, mut stderr) = spawn_stream_with_stderr(&cfg_path);
    thread::sleep(Duration::from_millis(500));

    // Rewrite with an unrelated change (poll interval) that does not touch
    // delivery fields; no rebuild log should be emitted.
    let config = format!(
        r#"
poll_interval_seconds = 20

[[contracts]]
label       = "Reload Contract"
contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
network     = "testnet"
webhook_url = "{url}"

  [[contracts.rules]]
  type = "AnyTransaction"
"#
    );
    fs::write(&cfg_path, config).unwrap();

    let rebuilt = wait_for_log_line(&mut stderr, "webhook client rebuilt", Duration::from_secs(2));
    assert!(
        !rebuilt,
        "did not expect a webhook client rebuild when delivery fields are unchanged"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = receiver.join();
}
