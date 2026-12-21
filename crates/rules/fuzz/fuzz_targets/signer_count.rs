#![no_main]

use libfuzzer_sys::fuzz_target;
use rules::transaction_signer_count;

fuzz_target!(|data: &[u8]| {
    // The decoder is fed untrusted base64 from Horizon. It must never panic,
    // and any `Some` result must be within the documented signer-count range.
    let input = String::from_utf8_lossy(data);
    if let Some(count) = transaction_signer_count(&input) {
        assert!(
            count <= 20,
            "transaction_signer_count returned out-of-range value: {count}"
        );
    }
});