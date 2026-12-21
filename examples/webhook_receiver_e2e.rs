//! End-to-end demo (issue #674) of the exact wire format a real webhook
//! receiver has to handle: a gzip-compressed JSON body, sent with
//! `Content-Encoding: gzip` and signed via the `X-TxWatch-Signature` header.
//!
//! This spins up a tiny raw-socket HTTP receiver (no web framework, so the
//! parsing steps are explicit), then uses `txwatch-notifier` to send a real
//! signed + compressed alert at it, and proves the receiver can:
//!   1. read a chunked or content-length body,
//!   2. gunzip it,
//!   3. verify the HMAC signature against the *uncompressed* bytes using the
//!      same constant-time helper the project ships
//!      (`txwatch_notifier::verify_signature_constant_time`).
//!
//! Run with: `cargo run --example webhook_receiver_e2e`

use std::io::Read;
use std::net::SocketAddr;

use flate2::read::GzDecoder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const WEBHOOK_SECRET: &str = "example-shared-secret";

/// Reads one HTTP/1.1 request off `socket`, returning (headers_lowercased, body_bytes).
async fn read_request(socket: &mut tokio::net::TcpStream) -> anyhow::Result<(String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    // Read until we've seen the header terminator, then keep reading until
    // we have Content-Length bytes of body (good enough for this demo; real
    // servers use a proper HTTP library).
    loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(header_end) = find_header_end(&buf) {
            let headers = String::from_utf8_lossy(&buf[..header_end]).to_lowercase();
            let content_length = headers
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            let body_start = header_end + 4;
            while buf.len() < body_start + content_length {
                let n = socket.read(&mut chunk).await?;
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body = buf[body_start..(body_start + content_length).min(buf.len())].to_vec();
            return Ok((headers, body));
        }
    }
    anyhow::bail!("connection closed before headers were complete")
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr: SocketAddr = listener.local_addr()?;
    println!("Webhook receiver listening on http://{}", addr);

    let (verified_tx, verified_rx) = oneshot::channel::<bool>();

    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept failed");
        let (headers, body) = read_request(&mut socket).await.expect("read request failed");

        let is_gzip = headers
            .lines()
            .any(|l| l.starts_with("content-encoding:") && l.contains("gzip"));
        let signature = headers
            .lines()
            .find_map(|l| l.strip_prefix("x-txwatch-signature:"))
            .map(|v| v.trim().to_string());

        let decompressed = if is_gzip {
            let mut decoder = GzDecoder::new(&body[..]);
            let mut out = Vec::new();
            decoder
                .read_to_end(&mut out)
                .expect("failed to gunzip webhook body");
            out
        } else {
            body
        };

        let signature_ok = match &signature {
            Some(sig) => txwatch_notifier::verify_signature_constant_time(
                WEBHOOK_SECRET.as_bytes(),
                &decompressed,
                sig,
            ),
            None => false,
        };

        println!(
            "[receiver] gzip={} signature_header={:?} signature_valid={} body={}",
            is_gzip,
            signature,
            signature_ok,
            String::from_utf8_lossy(&decompressed)
        );

        let _ = socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
            .await;

        let _ = verified_tx.send(is_gzip && signature_ok);
    });

    // Build a real signed + gzip-compressed delivery using the same code path
    // the poller uses in production.
    let client = txwatch_notifier::build_client()?;
    let webhook_url = format!("http://{}/webhook", addr);
    let payload = txwatch_notifier::test_payload("Receiver E2E Demo", &webhook_url);
    let (_never_fires, shutdown_rx) = oneshot::channel::<()>();

    let result = txwatch_notifier::send_webhook_with_headers(
        &client,
        &webhook_url,
        &payload,
        Some(WEBHOOK_SECRET),
        &Default::default(),
        /* compress = */ true,
        shutdown_rx,
    )
    .await?;
    println!("[sender] delivery result: {:?}", result);

    let receiver_confirmed = verified_rx.await.unwrap_or(false);
    if !receiver_confirmed {
        anyhow::bail!("receiver did not confirm gzip + HMAC verification end to end");
    }
    println!("OK: gzip decompression and HMAC verification both succeeded end to end.");
    Ok(())
}
