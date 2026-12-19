//! Rule evaluation throughput benchmark (issue #273; extended for #690).
//!
//! Establishes a baseline for `evaluate()` / `evaluate_with_tracker()` and
//! catches regressions as rules are added.
//! Run with: `cargo bench -p txwatch-rules`

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use txwatch_config::{AlertRule, Network};
use txwatch_rules::{evaluate, evaluate_with_tracker, EnrichedTransaction, SuccessRateTracker};

const CONTRACT_ID: &str = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HORIZON_BASE: &str = "https://horizon-testnet.stellar.org";
const EXPLORER_BASE: &str = "https://stellar.expert/explorer/testnet";

fn make_transactions(count: usize) -> Vec<EnrichedTransaction> {
    (0..count)
        .map(|i| EnrichedTransaction {
            hash: format!("bench{:08}", i),
            timestamp: "2024-06-01T10:00:00Z".parse().unwrap(),
            successful: i % 10 != 0,
            paging_token: i.to_string(),
            function_names: vec!["transfer".into()],
            amount_stroops: Some((i as u64 % 2_000) * 10_000_000),
            fee_charged_stroops: Some(100 + (i as u64 % 500)),
            operation_count: Some(1 + (i % 5) as u32),
            memo_type: None,
            memo: None,
            result_code: None,
            source_account: Some(format!("GACCOUNT{:08}", i)),
            ledger_sequence: Some(1_000_000 + i as u32),
        })
        .collect()
}

fn one_of_each_rule() -> Vec<AlertRule> {
    vec![
        AlertRule::AnyTransaction,
        AlertRule::TransactionFailed,
        AlertRule::LargeTransfer { threshold_xlm: 1_000 },
        AlertRule::FunctionCalled { function_name: "withdraw".into() },
        AlertRule::AdminFunctionCalled { function_names: vec!["set_admin".into(), "upgrade".into()] },
        AlertRule::HighFee { threshold_stroops: 10_000, threshold_xlm: None },
        AlertRule::LedgerSequenceRange { from: 1_000, to: 2_000 },
    ]
}

fn evaluate_all(rules: &[AlertRule], txs: &[EnrichedTransaction]) -> usize {
    txs.iter()
        .map(|tx| {
            black_box(evaluate(
                "Bench",
                CONTRACT_ID,
                &Network::Testnet,
                HORIZON_BASE,
                EXPLORER_BASE,
                rules,
                None,
                tx,
            ))
            .len()
        })
        .sum()
}

/// Same workload as `evaluate_all`, but driving `evaluate_with_tracker`
/// directly with a single `SuccessRateTracker` that persists across every
/// transaction in the batch — mirrors how the poller actually calls this
/// path per polling cycle (issue #690).
fn evaluate_with_tracker_all(
    rules: &[AlertRule],
    txs: &[EnrichedTransaction],
    tracker: &mut SuccessRateTracker,
) -> usize {
    txs.iter()
        .map(|tx| {
            black_box(evaluate_with_tracker(
                "Bench",
                CONTRACT_ID,
                &Network::Testnet,
                HORIZON_BASE,
                EXPLORER_BASE,
                rules,
                None,
                tx,
                tracker,
            ))
            .len()
        })
        .sum()
}

fn bench_rule_evaluation(c: &mut Criterion) {
    let mut group = c.benchmark_group("rule_evaluation");

    // Scenario 1: single AnyTransaction rule, 10,000 transactions.
    let txs_10k = make_transactions(10_000);
    let single_rule = vec![AlertRule::AnyTransaction];
    group.throughput(Throughput::Elements(txs_10k.len() as u64));
    group.bench_function("single_any_transaction_rule_10k_txs", |b| {
        b.iter(|| evaluate_all(&single_rule, &txs_10k))
    });

    let txs_1k = make_transactions(1_000);

    // Scenario 2: one rule of each type, 1,000 transactions.
    let six_rules = one_of_each_rule();
    group.throughput(Throughput::Elements(txs_1k.len() as u64));
    group.bench_function("six_rules_one_of_each_type_1k_txs", |b| {
        b.iter(|| evaluate_all(&six_rules, &txs_1k))
    });

    // Scenario 3: 50 FunctionCalled rules (worst-case rule count), 1,000 transactions.
    let fifty_rules: Vec<AlertRule> = (0..50)
        .map(|i| AlertRule::FunctionCalled { function_name: format!("fn_{:02}", i) })
        .collect();
    group.throughput(Throughput::Elements(txs_1k.len() as u64));
    group.bench_function("fifty_function_called_rules_1k_txs", |b| {
        b.iter(|| evaluate_all(&fifty_rules, &txs_1k))
    });

    group.finish();
}

/// Issue #690: `evaluate_with_tracker` is the path actually exercised by the
/// poller's per-cycle loop (a single tracker reused across every transaction
/// it sees for a contract). `evaluate()` on its own allocates a fresh
/// tracker per call and so never exercises the rolling success-ratio window
/// growing over many transactions — this benchmark closes that gap.
fn bench_evaluate_with_tracker(c: &mut Criterion) {
    let mut group = c.benchmark_group("evaluate_with_tracker");

    let txs_10k = make_transactions(10_000);
    let six_rules = one_of_each_rule();
    group.throughput(Throughput::Elements(txs_10k.len() as u64));
    group.bench_function("persistent_tracker_six_rules_10k_txs", |b| {
        b.iter(|| {
            let mut tracker = SuccessRateTracker::new();
            evaluate_with_tracker_all(&six_rules, &txs_10k, &mut tracker)
        })
    });

    // Many distinct contract IDs sharing one tracker, to exercise the
    // per-contract HashMap<String, VecDeque<bool>> growth path rather than a
    // single contract's window.
    let many_contract_txs: Vec<EnrichedTransaction> = make_transactions(2_000);
    group.throughput(Throughput::Elements(many_contract_txs.len() as u64));
    group.bench_function("persistent_tracker_many_contracts_2k_txs", |b| {
        b.iter(|| {
            let mut tracker = SuccessRateTracker::new();
            let mut total = 0usize;
            for (i, tx) in many_contract_txs.iter().enumerate() {
                let contract_id = format!("CONTRACT_{:04}", i % 25);
                total += black_box(evaluate_with_tracker(
                    "Bench",
                    &contract_id,
                    &Network::Testnet,
                    HORIZON_BASE,
                    EXPLORER_BASE,
                    &six_rules,
                    None,
                    tx,
                    &mut tracker,
                ))
                .len();
            }
            total
        })
    });

    group.finish();
}

criterion_group!(benches, bench_rule_evaluation, bench_evaluate_with_tracker);
criterion_main!(benches);
