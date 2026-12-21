# Environment Variables

TxWatch reads a small set of environment variables at startup. The healthcheck
command also accepts endpoint addresses through environment variables.
Everything else is configured through the TOML file described in
[configuration.md](configuration.md).

| Variable | Description | Default | Example |
| --- | --- | --- | --- |
| `TXWATCH_CONFIG` | Path to the TOML configuration file loaded at startup. | `config/example.toml` | `TXWATCH_CONFIG=/etc/txwatch/config.toml` |
| `TXWATCH_STREAM_TOKEN` | Bearer token required to connect to the SSE `/stream` endpoint when it is enabled with `--stream-addr`. | unset (no auth) | `TXWATCH_STREAM_TOKEN=change-me` |
| `TXWATCH_STREAM_SIGNING_SECRET` | HMAC-SHA256 secret that signs every SSE event envelope (`signature` + `signed_fields`) using the same scheme as webhook signatures. | unset (unsigned stream) | `TXWATCH_STREAM_SIGNING_SECRET=sse-hmac-secret` |
| `RUST_LOG` | Log verbosity filter for the `tracing` subscriber (e.g. `info`, `debug`, or per-crate filters). | `info` | `RUST_LOG=txwatch=debug,info` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP collector endpoint used when OpenTelemetry export is enabled. | unset (export disabled) | `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` |
| `OTEL_SERVICE_NAME` | Service name reported to the OpenTelemetry collector. | `txwatch` | `OTEL_SERVICE_NAME=txwatch-prod` |
| `OTEL_SDK_DISABLED` | When `true`, disables OpenTelemetry export entirely. | `false` | `OTEL_SDK_DISABLED=true` |

## Notes

- `TXWATCH_CONFIG` is the only variable required to point TxWatch at a
  configuration file; without it the default path is used.
- Healthcheck endpoint variables are optional and are only used by the
  `healthcheck` subcommand; they do not enable or bind those listeners.
- `RUST_LOG` follows the standard `tracing`/`env_logger` filter syntax, so you
  can raise verbosity for a single crate without flooding logs from others.
- The `OTEL_*` variables are only consulted when OpenTelemetry export is
  compiled in and enabled; leaving them unset keeps export off.

## Environment variable interpolation in config

Some configuration fields accept a whole-value `${VAR_NAME}` reference. TxWatch
resolves these references after the TOML file is parsed and before validation.
Only a value that is **exactly** `${VAR_NAME}` is supported, where `VAR_NAME`
contains ASCII letters, digits, and underscores. Values without a `$` reference
pass through unchanged. Other `$` forms (`$VAR`, `${VAR:-default}`,
`prefix-${VAR}`, `${VAR}-suffix`, or `${}`) are rejected with an
`unsupported env var interpolation` error; richer forms are tracked separately
in issue #319.

### Currently interpolable fields

| Field | Interpolable | Missing-variable behaviour | Redaction guarantee |
| --- | --- | --- | --- |
| `contracts[].webhook_url` | Yes (whole value only) | Hard error before validation; the error names the missing variable. | Not redacted. Do not put credentials in the URL. |
| `contracts[].webhook_secret` | Yes (whole value only) | Hard error before validation; the error names the missing variable. | Resolved into `SecretString`. `Debug` and `Display` print `<redacted>`. Startup debug logging names the environment variable only, never its value. |
| `contracts[].webhook_headers.<name>` | Yes (whole value only) | Hard error before validation; the error names the contract, header, and missing variable. | The resolved value is not included in errors and is marked sensitive on the outgoing HTTP header. Resolution errors describe the variable by name only. |

No partial configuration is returned when interpolation fails: `from_file` stops
with an error, so validation and network startup do not continue. The table is
cross-checked by the unit test `env_interpolation_docs_cover_every_supported_field`
in `crates/config/src/lib.rs`.

### Failure and redaction tests

The following tests in `crates/config/src/lib.rs` lock these guarantees:

- `env_interpolation_resolves_braced_var` — valid `${VAR_NAME}` resolution.
- `env_interpolation_passes_plain_values_through` — plain values stay unchanged.
- `env_interpolation_rejects_unsupported_patterns` — rejected `$` forms.
- `env_interpolation_missing_var_names_variable_for_all_supported_fields` —
  missing variables fail hard and the error names the variable for URL, secret,
  and header fields.
- `secret_string_debug_and_display_are_redacted` — `SecretString` never formats
  its value.
- `webhook_secret_env_var_is_logged_by_name_only` — startup logging names the
  variable, not the secret value.

### Planned, not yet supported

The following fields do **not** currently resolve `${VAR_NAME}` references.
Writing one there leaves the literal text in place and will normally fail
validation instead; this is listed so operators do not assume support before
the interpolation paths are added.

| Field | Status |
| --- | --- |
| `contracts[].horizon_url` | Not yet interpolable. |
| `contracts[].tls.client_cert` | Not yet interpolable. |
| `contracts[].tls.client_key` | Not yet interpolable. |
| `contracts[].tls.ca_cert` | Not yet interpolable. |
| `contracts[].webhook_tls_cert_pem` | Not yet interpolable. |

See [configuration.md](configuration.md) for the TOML options and
[../README.md](../README.md) for a quick start.
