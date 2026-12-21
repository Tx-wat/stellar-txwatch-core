use std::{env, fs, process::Command};

fn txwatch_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_txwatch"))
}

#[test]
fn span_errors_render_source_excerpt_and_caret() {
    let dir = env::temp_dir();
    let cases = [
        (
            "type-mismatch.toml",
            include_str!("../../config/tests/fixtures/type-mismatch.toml"),
            1,
            "poll_interval_seconds = \"not-a-number\"",
            24,
        ),
        (
            "duplicate-key.toml",
            include_str!("../../config/tests/fixtures/duplicate-key.toml"),
            2,
            "poll_interval_seconds = 15",
            0,
        ),
        (
            "malformed-toml.toml",
            include_str!("../../config/tests/fixtures/malformed-toml.toml"),
            2,
            "contracts = [",
            12,
        ),
    ];

    for (name, fixture, line_number, excerpt, caret_column) in cases {
        let path = dir.join(format!("txwatch_diagnostic_{name}"));
        fs::write(&path, fixture).unwrap();
        let output = txwatch_bin()
            .args(["--config", path.to_str().unwrap(), "validate"])
            .output()
            .expect("failed to run txwatch");
        let _ = fs::remove_file(&path);

        assert!(!output.status.success(), "{name} should fail validation");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let expected = format!(
            "{}:{}:{}\n{}\n{}^",
            path.display(),
            line_number,
            caret_column + 1,
            excerpt,
            " ".repeat(caret_column)
        );
        assert!(
            stderr.contains(&expected),
            "expected diagnostic block for {name}:\n{expected}\nactual stderr:\n{stderr}"
        );
    }
}

#[test]
fn semantic_validation_errors_do_not_gain_source_excerpt() {
    let path = env::temp_dir().join("txwatch_diagnostic_semantic.toml");
    fs::write(
        &path,
        include_str!("../../config/tests/fixtures/broken-example.toml"),
    )
    .unwrap();
    let output = txwatch_bin()
        .args(["--config", path.to_str().unwrap(), "validate"])
        .output()
        .expect("failed to run txwatch");
    let _ = fs::remove_file(&path);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("threshold_xlm must be > 0"), "{stderr}");
    assert!(!stderr.contains("threshold_xlm = 0\n"), "{stderr}");
    assert!(!stderr.contains("\n^"), "{stderr}");
}
