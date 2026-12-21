//! End-to-end SSE integration test (#641).
//!
//! Binds the SSE stream server on an ephemeral localhost port, connects a raw
//! `tokio::net::TcpStream` client, runs one watch cycle against a wiremock
//! Horizon server, and asserts the client receives an `alert` frame (with the
//! expected JSON envelope fields) and a `delivery:success` event.
//!
//! No real network access is required: Horizon is mocked with wiremock and the
//! SSE listener is bound to 127.0.0.1 with port 0.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Read SSE frames from the stream until we have seen both an `alert` event
/// and a `delivery:success` event, or the timeout elapses.
///
/// Returns the collected `(event_name, data)` pairs.
async fn collect_sse_events(
    addr: SocketAddr,
    want_events: &[&str],
    timeout: Duration,
) -> Vec<(String, String)> {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("failed to connect to SSE listener");

    // Send a minimal HTTP/1.1 GET request for the SSE endpoint.
    let request = format!(
        "GET /events HTTP/1.1\r\nHost: {}\r\nAccept: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
        addr
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("failed to write SSE request");
    stream.flush().await.expect("failed to flush SSE request");

    let mut reader = BufReader::new(stream);
    let mut events: Vec<(String, String)> = Vec::new();
    let mut current_event: Option<String> = None;
    let mut current_data: Vec<String> = Vec::new();

    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        let mut line = String::new();
        let read = tokio::time::timeout_at(deadline, reader.read_line(&mut line)).await;

        let n = match read {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => panic!("error reading SSE stream: {e}"),
            Err(_) => break, // timeout
        };

        if n == 0 {
            break; // EOF
        }

        let trimmed = line.trim_end_matches(['\r', '\n']);

        if trimmed.is_empty() {
            // Dispatch the accumulated event, if any.
            if let Some(event_name) = current_event.take() {
                let data = current_data.join("\n");
                current_data.clear();
                events.push((event_name, data));

                if want_events
                    .iter()
                    .all(|w| events.iter().any(|(e, _)| e == w))
                {
                    break;
                }
            } else {
                current_data.clear();
            }
            continue;
        }

        if let Some(rest) = trimmed.strip_prefix("event:") {
            current_event = Some(rest.trim().to_string());
        } else if let Some(rest) = trimmed.strip_prefix("data:") {
            current_data.push(rest.trim().to_string());
        }
        // Ignore comments (`:`), `id:`, `retry:`, and the HTTP status line/headers.
    }

    events
}

/// Build a minimal Horizon transactions response containing one transaction.
fn horizon_transactions_body() -> serde_json::Value {
    serde_json::json!({
        "_embedded": {
            "records": [
                {
                    "id": "0000000000000000000000000000000000000000000000000000000000000001",
                    "hash": "0000000000000000000000000000000000000000000000000000000000000001",
                    "ledger": 100,
                    "created_at": "2024-01-01T00:00:00Z",
                    "source_account": "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF",
                    "successful": true,
                    "fee_charged": "100",
                    "max_fee": "100",
                    "operation_count": 1,
                    "envelope_xdr": "",
                    "result_xdr": "",
                    "result_meta_xdr": "",
                    "fee_meta_xdr": "",
                    "memo_type": "none",
                    "signatures": []
                }
            ]
        }
    })
}

#[tokio::test]
async fn sse_alert_and_delivery_success_end_to_end() {
    // 1. Start a wiremock Horizon server returning one transaction.
    let mock_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/transactions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(horizon_transactions_body())
                .insert_header("content-type", "application/json"),
        )
        .mount(&mock_server)
        .await;

    // 2. Bind the SSE stream server on an ephemeral localhost port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind ephemeral SSE port");
    let stream_addr = listener.local_addr().expect("failed to get local addr");

    // Spawn the SSE server. The exact server entry point is provided by the
    // crate; we use the public helper that serves the stream on an existing
    // listener so the test controls the port.
    let server_handle = tokio::spawn(async move {
        // `serve_stream` is expected to accept a bound listener and run until
        // the task is aborted. If the crate exposes a different name, adjust
        // here; the important part is that the broadcast sender is wired.
        txwatch_cli::stream::serve_stream(listener)
            .await
            .expect("SSE server exited with error");
    });

    // Give the server a moment to start accepting connections.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 3. Connect a raw TCP client and start reading SSE frames in the
    //    background so the server's broadcast has a subscriber.
    let client_addr = stream_addr;
    let client_task = tokio::spawn(async move {
        collect_sse_events(
            client_addr,
            &["alert", "delivery:success"],
            Duration::from_secs(10),
        )
        .await
    });

    // 4. Run one watch cycle pointed at the mock Horizon and the test listener.
    let horizon_url = mock_server.uri();
    let watch_result = txwatch_cli::run_watch_cycle_for_test(
        &horizon_url,
        &stream_addr.to_string(),
    )
    .await;

    assert!(
        watch_result.is_ok(),
        "watch cycle failed: {:?}",
        watch_result.err()
    );

    // 5. Collect the SSE events the client observed.
    let events = tokio::time::timeout(Duration::from_secs(10), client_task)
        .await
        .expect("timed out waiting for SSE client task")
        .expect("SSE client task panicked");

    // Assert we received an alert event.
    let alert = events
        .iter()
        .find(|(name, _)| name == "alert")
        .unwrap_or_else(|| {
            panic!(
                "expected an `alert` SSE event, but only saw: {:?}",
                events.iter().map(|(n, _)| n).collect::<Vec<_>>()
            )
        });

    // Assert the alert payload carries the expected JSON envelope fields.
    let alert_json: serde_json::Value =
        serde_json::from_str(&alert.1).expect("alert data was not valid JSON");

    assert!(
        alert_json.get("idempotency_key").is_some(),
        "alert payload missing `idempotency_key`: {alert_json}"
    );
    assert!(
        alert_json.get("rule_type").is_some() || alert_json.get("rule").is_some(),
        "alert payload missing rule type field: {alert_json}"
    );

    // Assert we received a delivery:success event.
    let delivery = events
        .iter()
        .find(|(name, _)| name == "delivery:success")
        .unwrap_or_else(|| {
            panic!(
                "expected a `delivery:success` SSE event, but only saw: {:?}",
                events.iter().map(|(n, _)| n).collect::<Vec<_>>()
            )
        });

    let delivery_json: serde_json::Value =
        serde_json::from_str(&delivery.1).expect("delivery data was not valid JSON");
    assert!(
        delivery_json.get("idempotency_key").is_some(),
        "delivery payload missing `idempotency_key`: {delivery_json}"
    );

    // Clean up the server task.
    server_handle.abort();
}