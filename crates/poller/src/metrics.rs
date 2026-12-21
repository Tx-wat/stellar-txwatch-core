//! Prometheus metrics for TxWatch (enabled with the `metrics` feature flag).
//!
//! Exposes the following series:
//! - `txwatch_transactions_total`       — total transactions processed
//! - `txwatch_transactions_per_contract` — transactions processed, labelled by `contract`
//! - `txwatch_alerts_total`             — total alert payloads sent (rules matched)
//! - `txwatch_alerts_suppressed_total`  — total alerts suppressed, labelled by `reason`
//!   (`cooldown` | `cap` | `filter`)
//! - `txwatch_webhook_failures_total`   — total permanent webhook delivery failures
//! - `txwatch_enrichment_errors_total`  — transactions skipped because enrichment failed
//! - `txwatch_poll_cycles_total`        — total poll cycles per contract (labelled by `contract`)
//! - `txwatch_config_reload_errors_total` — config hot-reloads rejected (parse or validation failure)
//! - `txwatch_cursor_save_failures_total` — total failed cursor-file persistence attempts
//! - `txwatch_circuit_breaker_open_total` — total times a contract entered circuit-breaker state
//! - `txwatch_horizon_errors_total`     — total Horizon HTTP errors (labelled by `status_code`)
//! - `txwatch_sse_clients_connected`    — gauge of currently connected SSE clients
//! - `txwatch_sse_events_sent_total`    — total SSE events pushed, labelled by `event`
//! - `txwatch_sse_replayed_events_total` — total SSE events replayed from the replay buffer
//!
//! And histograms:
//! - `txwatch_horizon_latency_seconds`  — Horizon API request duration, labelled by `endpoint`
//! - `txwatch_webhook_latency_ms`       — webhook HTTP attempt latency in milliseconds
//!
//! And gauges:
//! - `txwatch_contracts_active`         — number of configured contracts, labelled by `state` (`enabled`/`disabled`) (issue #748)
//! - `txwatch_contracts_watched`        — number of watched contracts per network, labelled by `network` (issue #748)
//! - `txwatch_cursor_persist_lag_txs`   — paging tokens/transactions since the last cursor flush, labelled by `contract` (issue #751)
//!
//! An optional HTTP `/metrics` endpoint can be started by calling [`serve_metrics`].
//! It serves the Prometheus text exposition format on the configured bind address.

use anyhow::{Context, Result};
use prometheus::{
    register_int_counter, register_int_counter_vec, register_int_gauge, IntCounter, IntCounterVec,
    IntGauge,
};
use std::{net::SocketAddr, sync::OnceLock};

use http_body_util::Full;
use hyper::{body::Bytes, Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

// ── Counters ──────────────────────────────────────────────────────────────────

fn transactions_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_transactions_total",
            "Total Stellar transactions processed across all watched contracts"
        )
        .expect("register txwatch_transactions_total")
    })
}

fn alerts_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_alerts_total",
            "Total alert payloads sent (rules matched)"
        )
        .expect("register txwatch_alerts_total")
    })
}

fn alerts_suppressed_total() -> &'static IntCounterVec {
    static C: OnceLock<IntCounterVec> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter_vec!(
            "txwatch_alerts_suppressed_total",
            "Total alerts suppressed, labelled by reason (cooldown|cap|filter)",
            &["reason"]
        )
        .expect("register txwatch_alerts_suppressed_total")
    })
}

fn sse_clients_connected() -> &'static IntGauge {
    static G: OnceLock<IntGauge> = OnceLock::new();
    G.get_or_init(|| {
        register_int_gauge!(
            "txwatch_sse_clients_connected",
            "Number of currently connected SSE clients"
        )
        .expect("register txwatch_sse_clients_connected")
    })
}

fn sse_events_sent_total() -> &'static IntCounterVec {
    static C: OnceLock<IntCounterVec> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter_vec!(
            "txwatch_sse_events_sent_total",
            "Total SSE events pushed to clients, labelled by event name",
            &["event"]
        )
        .expect("register txwatch_sse_events_sent_total")
    })
}

fn sse_replayed_events_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_sse_replayed_events_total",
            "Total SSE events replayed from the replay buffer (Last-Event-ID)"
        )
        .expect("register txwatch_sse_replayed_events_total")
    })
}

fn enrichment_errors_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_enrichment_errors_total",
            "Transactions skipped because enrichment failed (the cursor still advances past them)"
        )
        .expect("register txwatch_enrichment_errors_total")
    })
}

fn webhook_failures_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_webhook_failures_total",
            "Total permanent webhook delivery failures (after all retries)"
        )
        .expect("register txwatch_webhook_failures_total")
    })
}

fn config_reload_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        let counter = register_int_counter!(
            "txwatch_config_reload_total",
            "Total configuration loads and reloads (starts at 1 for initial startup; see issue #227)"
        )
        .expect("register txwatch_config_reload_total");
        counter.inc(); // Starts at 1 for initial load
        counter
    })
}

fn config_reload_errors_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_config_reload_errors_total",
            "Total config hot-reloads rejected because the new file failed to parse or validate"
        )
        .expect("register txwatch_config_reload_errors_total")
    })
}

fn cursor_save_failures_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_cursor_save_failures_total",
            "Total failed attempts to persist the cursor file (see issue #460)"
        )
        .expect("register txwatch_cursor_save_failures_total")
    })
}

fn circuit_breaker_open_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_circuit_breaker_open_total",
            "Total times a contract entered circuit-breaker state after consecutive Horizon failures (see issue #374)"
        )
        .expect("register txwatch_circuit_breaker_open_total")
    })
}

fn horizon_rate_limits_total() -> &'static IntCounter {
    static C: OnceLock<IntCounter> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter!(
            "txwatch_horizon_rate_limits_total",
            "Total Horizon 429 Too Many Requests responses (see issue #574)"
        )
        .expect("register txwatch_horizon_rate_limits_total")
    })
}

fn poll_cycles_total() -> &'static IntCounterVec {
    static C: OnceLock<IntCounterVec> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter_vec!(
            "txwatch_poll_cycles_total",
            "Total poll cycles per contract (incremented after each poll attempt, success or failure)",
            &["contract"]
        )
        .expect("register txwatch_poll_cycles_total")
    })
}

fn horizon_errors_total() -> &'static IntCounterVec {
    static C: OnceLock<IntCounterVec> = OnceLock::new();
    C.get_or_init(|| {
        register_int_counter_vec!(
            "txwatch_horizon_errors_total",
            "Total Horizon HTTP errors by status code (see issue #581)",
            &["status_code"]
        )
        .expect("register txwatch_horizon_errors_total")
    })
}

// ── Gauges ────────────────────────────────────────────────────────────────────

fn contracts_active() -> &'static IntGaugeVec {
    static G: OnceLock<IntGaugeVec> = OnceLock::new();
    G.get_or_init(|| {
        register_int_gauge_vec!(
            "txwatch_contracts_active",
            "Number of configured contracts by state (enabled/disabled) (see issue #748)",
            &["state"]
        )
        .expect("register txwatch_contracts_active")
    })
}

fn contracts_watched() -> &'static IntGaugeVec {
    static G: OnceLock<IntGaugeVec> = OnceLock::new();
    G.get_or_init(|| {
        register_int_gauge_vec!(
            "txwatch_contracts_watched",
            "Number of watched contracts per network (see issue #748)",
            &["network"]
        )
        .expect("register txwatch_contracts_watched")
    })
}

fn cursor_persist_lag_txs() -> &'static IntGaugeVec {
    static G: OnceLock<IntGaugeVec> = OnceLock::new();
    G.get_or_init(|| {
        register_int_gauge_vec!(
            "txwatch_cursor_persist_lag_txs",
            "Paging tokens/transactions since the last cursor flush, per contract (see issue #751)",
            &["contract"]
        )
        .expect("register txwatch_cursor_persist_lag_txs")
    })
}

/// Increment the `txwatch_transactions_total` counter by `n`.
pub fn inc_transactions(n: u64) {
    transactions_total().inc_by(n);
}

/// Increment the `txwatch_alerts_total` counter by `n`.
pub fn inc_alerts(n: u64) {
    alerts_total().inc_by(n);
}

/// Increment the `txwatch_alerts_suppressed_total` counter for `reason` by `n`.
///
/// `reason` must be one of `"cooldown"`, `"cap"` or `"filter"`.
pub fn inc_alerts_suppressed(reason: &str, n: u64) {
    alerts_suppressed_total()
        .with_label_values(&[reason])
        .inc_by(n);
}

/// Increment the `txwatch_sse_clients_connected` gauge by 1 (client connected).
pub fn inc_sse_clients_connected() {
    sse_clients_connected().inc();
}

/// Decrement the `txwatch_sse_clients_connected` gauge by 1 (client disconnected).
pub fn dec_sse_clients_connected() {
    sse_clients_connected().dec();
}

/// Increment the `txwatch_sse_events_sent_total` counter for `event` by 1.
pub fn inc_sse_events_sent(event: &str) {
    sse_events_sent_total().with_label_values(&[event]).inc();
}

/// Increment the `txwatch_sse_replayed_events_total` counter by `n`.
pub fn inc_sse_replayed_events(n: u64) {
    sse_replayed_events_total().inc_by(n);
}

/// Increment the `txwatch_webhook_failures_total` counter by 1.
pub fn inc_webhook_failures() {
    webhook_failures_total().inc();
}

/// Increment the `txwatch_enrichment_errors_total` counter by 1.
pub fn inc_enrichment_errors() {
    enrichment_errors_total().inc();
}

/// Increment the `txwatch_config_reload_total` counter by 1.
/// Reference: Hot-reload on SIGHUP support (issue #227).
pub fn inc_config_reload() {
    config_reload_total().inc();
}

/// Increment the `txwatch_config_reload_errors_total` counter by 1.
///
/// Call this when a hot-reload is rejected (parse or validation failure) and
/// the previous config stays active.
pub fn inc_config_reload_errors() {
    config_reload_errors_total().inc();
}

/// Increment the `txwatch_cursor_save_failures_total` counter by 1.
///
/// Call this whenever persisting the cursor file fails, so that persistent
/// cursor-persistence breakage is visible to operators (issue #460).
pub fn inc_cursor_save_failures() {
    cursor_save_failures_total().inc();
}

/// Increment the `txwatch_circuit_breaker_open_total` counter by 1.
///
/// Call this whenever a contract transitions into the circuit-breaker open
/// state after consecutive Horizon failures (issue #374).
pub fn inc_circuit_breaker_open() {
    circuit_breaker_open_total().inc();
}

/// Increment the `txwatch_horizon_rate_limits_total` counter by 1.
///
/// Call this whenever Horizon responds with HTTP 429 Too Many Requests so that
/// rate limiting is observable separately from other errors (issue #574).
pub fn inc_horizon_rate_limits() {
    horizon_rate_limits_total().inc();
}

/// Increment the `txwatch_poll_cycles_total` counter for `contract` by 1.
///
/// Call this after each poll attempt, whether it succeeds or fails, so that a
/// stalled contract can be detected by the counter no longer incrementing.
pub fn inc_poll_cycle(contract: &str) {
    poll_cycles_total().with_label_values(&[contract]).inc();
}

/// Increment the `txwatch_horizon_errors_total` counter for `status_code` by 1.
///
/// Call this whenever a Horizon request returns a non-success HTTP status, so
/// that operators can distinguish e.g. 404 from 500 errors in dashboards
/// (issue #581).
pub fn inc_horizon_error(status_code: u16) {
    let label = status_code.to_string();
    horizon_errors_total().with_label_values(&[label.as_str()]).inc();
}

/// Increment the `txwatch_horizon_errors_total` counter for a non-numeric
/// `status_code` label, e.g. `"transport"` for a request that never received
/// an HTTP response at all (DNS/TCP/TLS/timeout failures) (see issue #679).
pub fn inc_horizon_error_label(label: &str) {
    horizon_errors_total().with_label_values(&[label]).inc();
}

/// Set the `txwatch_contracts_active` gauge for `state` (`enabled` or `disabled`).
///
/// Call this at startup and after each config reload so dashboards can track
/// capacity against `MAX_CONTRACTS` (issue #748).
pub fn set_contracts_active(state: &str, count: i64) {
    contracts_active().with_label_values(&[state]).set(count);
}

/// Set the `txwatch_contracts_watched` gauge for `network`.
///
/// Call this at startup and after each config reload so network mix drift is
/// visible (issue #748).
pub fn set_contracts_watched(network: &str, count: i64) {
    contracts_watched().with_label_values(&[network]).set(count);
}

/// Set the `txwatch_cursor_persist_lag_txs` gauge for `contract`.
///
/// Call this at flush cadence with the distance (in paging tokens or
/// transactions) between the newest in-memory cursor and the last flushed
/// cursor; it resets to 0 after a successful flush (issue #751).
pub fn set_cursor_persist_lag(contract: &str, lag: i64) {
    cursor_persist_lag_txs()
        .with_label_values(&[contract])
        .set(lag);
}

// ── /metrics HTTP endpoint ────────────────────────────────────────────────────

/// Serve the Prometheus `/metrics` endpoint on `addr`.
/// Spawns a background task and returns immediately.
pub async fn serve_metrics(addr: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind metrics endpoint on {}", addr))?;

    tracing::info!(addr = %addr, "Prometheus /metrics endpoint listening");

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let io = TokioIo::new(stream);
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, hyper::service::service_fn(handle_metrics))
                    .await;
            });
        }
    });

    Ok(())
}

async fn handle_metrics(
    _req: Request<hyper::body::Incoming>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    init_build_info();
    use prometheus::Encoder;
    let encoder = prometheus::TextEncoder::new();
    let mut buf = Vec::new();
    encoder
        .encode(&prometheus::gather(), &mut buf)
        .unwrap_or_default();
    Ok(Response::builder()
        .status(200)
        .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        .body(Full::new(Bytes::from(buf)))
        .unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn metrics_endpoint_content_type_header() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        serve_metrics(addr).await.unwrap();

        let client = reqwest::Client::new();
        let resp = client
            .get(format!("http://{}/metrics", addr))
            .send()
            .await
            .unwrap();

        assert_eq!(resp.status(), 200);
        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.starts_with("text/plain"), "unexpected content-type: {ct}");
    }

    #[test]
    fn horizon_errors_counter_registers_with_status_code_label() {
        inc_horizon_error(404);
        inc_horizon_error(500);
        let families = prometheus::gather();
        let family = families
            .iter()
            .find(|f| f.get_name() == "txwatch_horizon_errors_total")
            .expect("txwatch_horizon_errors_total should be registered");
        let labels: Vec<String> = family
            .get_metric()
            .iter()
            .flat_map(|m| m.get_label().iter().map(|l| l.get_name().to_string()))
            .collect();
        assert!(labels.iter().any(|l| l == "status_code"));
    }

    #[test]
    fn sse_metrics_register_with_expected_labels() {
        inc_sse_clients_connected();
        inc_sse_events_sent("alert");
        inc_sse_replayed_events(1);
        dec_sse_clients_connected();

        let families = prometheus::gather();
        assert!(families
            .iter()
            .any(|f| f.get_name() == "txwatch_sse_clients_connected"));
        assert!(families
            .iter()
            .any(|f| f.get_name() == "txwatch_sse_replayed_events_total"));
        let family = families
            .iter()
            .find(|f| f.get_name() == "txwatch_sse_events_sent_total")
            .expect("txwatch_sse_events_sent_total should be registered");
        let labels: Vec<String> = family
            .get_metric()
            .iter()
            .flat_map(|m| m.get_label().iter().map(|l| l.get_name().to_string()))
            .collect();
        assert!(labels.iter().any(|l| l == "event"));
    }

    #[test]
    fn alerts_suppressed_counter_registers_with_reason_label() {
        inc_alerts_suppressed("cooldown", 1);
        inc_alerts_suppressed("cap", 1);
        inc_alerts_suppressed("filter", 1);
        let families = prometheus::gather();
        let family = families
            .iter()
            .find(|f| f.get_name() == "txwatch_alerts_suppressed_total")
            .expect("txwatch_alerts_suppressed_total should be registered");
        let labels: Vec<String> = family
            .get_metric()
            .iter()
            .flat_map(|m| m.get_label().iter().map(|l| l.get_name().to_string()))
            .collect();
        assert!(labels.iter().any(|l| l == "reason"));
    }
}
