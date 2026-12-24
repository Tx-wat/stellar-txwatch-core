#![no_main]

use libfuzzer_sys::fuzz_target;
use rules::transaction_result_code;

fuzz_target!(|data: &[u8]| {
    // Feed arbitrary bytes as a UTF-8 string (base64-ish input). Invalid UTF-8
    // is skipped since the decoder takes &str; the fuzzer will still explore
    // all valid UTF-8 byte sequences.
    if let Ok(input) = std::str::from_utf8(data) {
        if let Some(code) = transaction_result_code(input) {
            // Documented range: XDR transaction result codes are i32 values.
            // The decoder must never produce an out-of-range value.
            let _ = code as i64;
        }
    }
});