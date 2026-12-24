| Key | Default | Notes |
|---|---|---|
| `poll_interval_seconds` | `(required)` | Seconds between poll cycles; must be >= 5. |
| `webhook_timeout_seconds` | `15` | Per-request webhook delivery timeout. |
| `http_pool_max_idle_per_host` | `10` | Idle connections per host. |
| `http_tcp_keepalive_secs` | `30` | TCP keepalive; 0 disables. |
| `max_alerts_per_cycle` | `(none)` | Unlimited when unset. |
| `include_xdr_refs` | `false` | #703: append raw XDR reference fields to payloads. |
| `horizon_startup_check` | `false` | Warn-only Horizon startup probe. |
| `contracts.enabled` | `true` | Set false to pause a contract. |
| `contracts.webhook_compress` | `false` | Gzip webhook bodies. |
| `contracts.webhook_rule_filter` | `[]` | Empty list delivers all rule types. |
| `contracts.include_xdr_refs` | `false` | #703 per-contract XDR knob; enables the fields when true. |
