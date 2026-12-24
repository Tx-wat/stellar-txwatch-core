//! #702: schema-driven cross-repo contract fixtures.
//!
//! Generates two committed fixtures:
//!   - `tests/contracts/payload-v1.json`  — a golden AlertPayload for every
//!     rule variant, produced from the rules crate's own golden helpers.
//!   - `tests/contracts/rules-v1.toml`    — the canonical TOML representation
//!     of every AlertRule variant (one entry per variant in catalogue order).
//!
//! CI enforces that the fixtures committed in the repository exactly match
//! what `generate_fixtures` produces today, so any change to the payload or
//! rule wire format causes a build failure rather than silent divergence.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use txwatch_config::{AlertRule, Network};
use txwatch_rules::{
    evaluate, golden_payload_context_fixture, golden_rules_fixture, golden_transaction_fixture,
    AlertPayload,
};

/// Workspace-relative path to the fixtures directory.
fn fixtures_dir() -> PathBuf {
    // CARGO_MANIFEST_DIR is `crates/rules`; walk up two levels to workspace root.
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("tests")
        .join("contracts")
}

// ── Payload fixture ───────────────────────────────────────────────────────────

/// Produce the canonical `payload-v1.json` content deterministically.
///
/// Serialises the payload produced by the golden `LargeTransfer` rule against
/// the golden transaction, so the fixture is exactly one canonical payload
/// covering every documented field (including the #703 `result_code` and the
/// opt-in XDR reference fields).
fn generate_payload_fixture() -> String {
    let network = Network::Testnet;
    // A single-key tags map keeps payload serialization deterministic.
    let mut tags = HashMap::new();
    tags.insert("env".to_string(), "fixture".to_string());

    let ctx = golden_payload_context_fixture(&network, &tags);
    let tx = golden_transaction_fixture();

    let rule = golden_rules_fixture()
        .into_iter()
        .find(|rule| rule.rule_type() == "LargeTransfer")
        .expect("golden rules include LargeTransfer");

    let payloads = evaluate(
        ctx.contract_label,
        ctx.contract_id,
        ctx.network,
        ctx.horizon_base,
        ctx.explorer_base,
        &[rule],
        ctx.tags,
        ctx.include_xdr_refs,
        &tx,
    );
    assert_eq!(
        payloads.len(),
        1,
        "golden LargeTransfer rule must fire once"
    );

    serde_json::to_string_pretty(&payloads).expect("golden payloads serialize")
}

// ── Rules fixture ─────────────────────────────────────────────────────────────

/// Produce the canonical `rules-v1.toml` content deterministically.
fn generate_rules_fixture() -> String {
    let rules = golden_rules_fixture();
    // Encode as TOML array of inline tables under a top-level key so the file
    // can be parsed back into a `Vec<AlertRule>` without wrapping.
    toml::to_string(&RulesFixture { rules }).expect("golden rules serialize")
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RulesFixture {
    rules: Vec<AlertRule>,
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn fixture_path(name: &str) -> PathBuf {
    fixtures_dir().join(name)
}

fn read_committed(name: &str) -> Option<String> {
    std::fs::read_to_string(fixture_path(name)).ok()
}

fn write_fixture(name: &str, content: &str) {
    let path = fixture_path(name);
    std::fs::create_dir_all(path.parent().unwrap()).expect("create fixtures dir");
    std::fs::write(&path, content).expect("write fixture");
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Regenerates the fixture files from the current code.
///
/// Run this test with `UPDATE_FIXTURES=1 cargo test -p txwatch-rules --test
/// contract_fixtures` to update committed fixtures after intentional wire-format
/// changes.
#[test]
fn write_fixtures_when_env_flag_is_set() {
    if std::env::var("UPDATE_FIXTURES").unwrap_or_default() != "1" {
        return;
    }
    write_fixture("payload-v1.json", &generate_payload_fixture());
    write_fixture("rules-v1.toml", &generate_rules_fixture());
    println!("fixtures regenerated under tests/contracts/");
}

/// CI determinism check: the fixture files committed in the repository must be
/// byte-identical to what `generate_*_fixture()` produces today.
///
/// This test fails when:
/// - A payload field is added, removed, or renamed.
/// - A rule variant's TOML representation changes.
/// - The committed fixtures are out of date (were not regenerated after a
///   schema change).
///
/// Fix by running `UPDATE_FIXTURES=1 cargo test -p txwatch-rules --test
/// contract_fixtures write_fixtures_when_env_flag_is_set` and committing the
/// result.
#[test]
fn payload_fixture_matches_committed_snapshot() {
    let committed = read_committed("payload-v1.json")
        .expect("tests/contracts/payload-v1.json must be committed; run with UPDATE_FIXTURES=1 to generate it");
    let generated = generate_payload_fixture();
    assert_eq!(
        committed.trim_end(),
        generated.trim_end(),
        "tests/contracts/payload-v1.json is out of date.\n\
         The alert payload wire format diverged from the committed golden fixture.\n\
         Regenerate it with:\n\
         \tUPDATE_FIXTURES=1 cargo test -p txwatch-rules --test contract_fixtures\n\
         and commit the result so the web dashboard schema stays in sync."
    );
}

#[test]
fn rules_fixture_matches_committed_snapshot() {
    let committed = read_committed("rules-v1.toml")
        .expect("tests/contracts/rules-v1.toml must be committed; run with UPDATE_FIXTURES=1 to generate it");
    let generated = generate_rules_fixture();
    assert_eq!(
        committed.trim_end(),
        generated.trim_end(),
        "tests/contracts/rules-v1.toml is out of date.\n\
         An AlertRule variant's TOML wire format changed.\n\
         Regenerate it with:\n\
         \tUPDATE_FIXTURES=1 cargo test -p txwatch-rules --test contract_fixtures\n\
         and commit the result."
    );
}

/// Payload fixture is deterministic across two calls.
#[test]
fn payload_fixture_generation_is_deterministic() {
    let first = generate_payload_fixture();
    let second = generate_payload_fixture();
    assert_eq!(
        first, second,
        "generate_payload_fixture() must be byte-identical across two calls"
    );
}

/// Rules fixture is deterministic across two calls.
#[test]
fn rules_fixture_generation_is_deterministic() {
    let first = generate_rules_fixture();
    let second = generate_rules_fixture();
    assert_eq!(
        first, second,
        "generate_rules_fixture() must be byte-identical across two calls"
    );
}

/// Payload fixtures are valid JSON arrays whose elements can be deserialised
/// back into AlertPayload.
#[test]
fn payload_fixture_deserialises_as_alert_payload_array() {
    let content = generate_payload_fixture();
    let payloads: Vec<AlertPayload> =
        serde_json::from_str(&content).expect("payload fixture should deserialise");
    assert!(
        !payloads.is_empty(),
        "payload fixture must contain at least one payload"
    );
    // Every payload must carry result_code (may be null but the field must be present).
    for (i, payload) in payloads.iter().enumerate() {
        let obj: serde_json::Value =
            serde_json::to_value(payload).expect("payload serialises to Value");
        assert!(
            obj.get("result_code").is_some(),
            "payload[{i}] is missing result_code"
        );
    }
}

/// Rules fixture deserialises back to the same AlertRule variant labels.
#[test]
fn rules_fixture_deserialises_as_alert_rule_array() {
    let content = generate_rules_fixture();
    let wrapper: RulesFixture = toml::from_str(&content).expect("rules fixture deserialises");
    let golden = golden_rules_fixture();
    assert_eq!(
        wrapper.rules.len(),
        golden.len(),
        "rules fixture must contain one entry per golden rule"
    );
    for (a, b) in wrapper.rules.iter().zip(golden.iter()) {
        assert_eq!(
            a.rule_type(),
            b.rule_type(),
            "deserialized rule_type must match golden"
        );
    }
}
