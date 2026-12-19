//! Batched webhook payload serialization benchmark (issue #690).
//!
//! `BatchedAlertPayload` (Issue #557) is what actually goes over the wire
//! when `batch_alerts_per_tx` is enabled: all rules firing on one
//! transaction are grouped into a single JSON body. This establishes a
//! throughput baseline for serializing that body at realistic batch sizes,
//! so a future change to `AlertPayload`/`BatchedAlertPayload` (e.g. adding a
//! field) can be checked for serialization regressions.
//!
//! Run with: `cargo bench -p txwatch-notifier`

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use txwatch_config::{AlertRule, Network};
use txwatch_notifier::BatchedAlertPayload;
use txwatch_rules::{evaluate, EnrichedTransaction};

const CONTRACT_ID: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HORIZON_BASE: &str = "https://horizon-testnet.stellar.org";
const EXPLORER_BASE: &str = "https://stellar.expert/explorer/testnet";

fn make_tx(i: usize) -> EnrichedTransaction {
    EnrichedTransaction {
        hash: format!("bench{:08}", i),
        timestamp: "2024-06-01T10:00:00Z".parse().unwrap(),
        successful: true,
        paging_token: i.to_string(),
        function_names: vec!["transfer".into(), "set_admin".into()],
        amount_stroops: Some(5_000 * 10_000_000),
        fee_charged_stroops: Some(150),
        operation_count: Some(2),
        memo_type: Some("text".into()),
        memo: Some("bench memo".into()),
        result_code: None,
        source_account: Some(format!("GACCOUNT{:08}", i)),
        ledger_sequence: Some(1_000_000 + i as u32),
    }
}

/// Rules chosen so every one of them fires on `make_tx`, producing a
/// worst-case (fully populated) batch.
fn all_firing_rules() -> Vec<AlertRule> {
    vec![
        AlertRule::AnyTransaction,
        AlertRule::LargeTransfer { threshold_xlm: 1_000 },
        AlertRule::FunctionCalled { function_name: "transfer".into() },
        AlertRule::AdminFunctionCalled { function_names: vec!["set_admin".into()] },
        AlertRule::HighFee { threshold_stroops: 100, threshold_xlm: None },
    ]
}

fn make_batch(i: usize, rules: &[AlertRule]) -> BatchedAlertPayload {
    let tx = make_tx(i);
    let payloads = evaluate(
        "Bench",
        CONTRACT_ID,
        &Network::Testnet,
        HORIZON_BASE,
        EXPLORER_BASE,
        rules,
        None,
        &tx,
    );
    BatchedAlertPayload {
        transaction_hash: tx.hash,
        rule_count: payloads.len(),
        rules_triggered: payloads,
    }
}

fn bench_batched_serialization(c: &mut Criterion) {
    let rules = all_firing_rules();

    let mut group = c.benchmark_group("batched_payload_serialization");

    // Scenario 1: 1,000 single-transaction batches, each with every rule
    // firing (5 AlertPayloads per batch) — the realistic worst case for a
    // chatty contract with `batch_alerts_per_tx = true`.
    let batches_1k: Vec<BatchedAlertPayload> =
        (0..1_000).map(|i| make_batch(i, &rules)).collect();
    group.throughput(Throughput::Elements(batches_1k.len() as u64));
    group.bench_function("serialize_1k_batches_5_rules_each", |b| {
        b.iter(|| {
            let mut total_len = 0usize;
            for batch in &batches_1k {
                let json = black_box(serde_json::to_vec(batch).unwrap());
                total_len += json.len();
            }
            total_len
        })
    });

    // Scenario 2: a single large batch (50 rules firing on one transaction),
    // exercising serialization of a wide `rules_triggered` array.
    let wide_rules: Vec<AlertRule> = (0..50)
        .map(|i| AlertRule::FunctionCalled { function_name: format!("fn_{:02}", i) })
        .collect();
    let wide_tx = EnrichedTransaction {
        function_names: (0..50).map(|i| format!("fn_{:02}", i)).collect(),
        ..make_tx(0)
    };
    let wide_payloads = evaluate(
        "Bench",
        CONTRACT_ID,
        &Network::Testnet,
        HORIZON_BASE,
        EXPLORER_BASE,
        &wide_rules,
        None,
        &wide_tx,
    );
    let wide_batch = BatchedAlertPayload {
        transaction_hash: wide_tx.hash.clone(),
        rule_count: wide_payloads.len(),
        rules_triggered: wide_payloads,
    };
    group.throughput(Throughput::Elements(1));
    group.bench_function("serialize_single_batch_50_rules", |b| {
        b.iter(|| black_box(serde_json::to_vec(&wide_batch).unwrap()).len())
    });

    group.finish();
}

criterion_group!(benches, bench_batched_serialization);
criterion_main!(benches);
