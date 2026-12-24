# OpenTelemetry Trace Export

TxWatch can export distributed traces over OTLP when built with the
`opentelemetry` feature. This guide covers enabling the feature, configuring the
exporter, and running a local tracing backend.

## Enabling the feature

Build (or install) the CLI with the `opentelemetry` feature flag:

```bash
cargo build --release --features opentelemetry
```

Without the feature the exporter is compiled out and the environment variables
below are ignored.

## Configuration

The OTLP exporter is configured entirely through standard OpenTelemetry
environment variables, so no TOML changes are required.

| Variable | Description |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Base URL of the OTLP collector/gateway that receives spans (e.g. `http://localhost:4317`). |
| `OTEL_SERVICE_NAME` | Logical service name attached to every span. Use a stable value so traces are grouped correctly in your backend. |

Example:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4317"
export OTEL_SERVICE_NAME="txwatch"

txwatch --config config/example.toml
```

## Example: Jaeger

Jaeger accepts OTLP directly on its collector ports. Run it with Docker:

```bash
docker run --rm -p 16686:16686 -p 4317:4317 -p 4318:4318 \
  jaegertracing/all-in-one:latest
```

Then point TxWatch at the OTLP gRPC endpoint and open the Jaeger UI at
<http://localhost:16686>:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4317"
export OTEL_SERVICE_NAME="txwatch"

txwatch --config config/example.toml
```

## Example: Grafana Tempo

Tempo ingests OTLP on port `4317` (gRPC) and `4318` (HTTP). A minimal
`docker-compose.yml`:

```yaml
services:
  tempo:
    image: grafana/tempo:latest
    command: ["-config.file=/etc/tempo.yaml"]
    volumes:
      - ./tempo.yaml:/etc/tempo.yaml
    ports:
      - "4317:4317"
      - "3200:3200"

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
```

With `tempo.yaml` enabling the OTLP receiver:

```yaml
server:
  http_listen_port: 3200

distributor:
  receivers:
    otlp:
      protocols:
        grpc:
          endpoint: 0.0.0.0:4317

storage:
  trace:
    backend: local
    local:
      path: /tmp/tempo/traces
```

Point TxWatch at Tempo and view traces in Grafana at <http://localhost:3000>:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4317"
export OTEL_SERVICE_NAME="txwatch"

txwatch --config config/example.toml
```

## Rule-tuning fields on poll-cycle spans

Each poll cycle emits a span that aggregates rule activity across the cycle. In
addition to transaction and alert counts, the span carries per-rule-type
evaluated/matched counters so you can tune rules without enabling per-miss debug
logging.

| Field | Description |
| --- | --- |
| `rule.<rule_type>.evaluated` | Number of transactions evaluated against rules of this type during the cycle. |
| `rule.<rule_type>.matched` | Number of those evaluations that matched at least one rule of this type. |

The field set is bounded by the configured rule types, so cardinality stays
predictable. The same numbers are also exposed as the optional, feature-gated
counter `txwatch_rule_evaluations_total{outcome}` with `outcome` set to
`evaluated` or `matched` (and a `rule_type` label), which lets you graph ratios
over time in Prometheus/Grafana.

### Interpreting the evaluated/matched ratio

- **High evaluated, near-zero matched** — rules are too narrow (thresholds too
  tight, `TimeWindow` windows too short, or filters too strict). Consider
  relaxing them.
- **High evaluated, high matched** — rules are firing broadly; check alert
  volume for noise.
- **Zero evaluated** — the contract is idle or no transactions reach the rule
  type; this is not a rule-tuning signal.

The per-contract 60-second summary line also prints the evaluated/matched ratio
for each rule type, giving a quick tuning loop alongside dry-run per-rule match
reports.

## Verifying export

If no spans appear in your backend, check that:

- the binary was built with `--features opentelemetry`;
- `OTEL_EXPORTER_OTLP_ENDPOINT` is reachable from the TxWatch host; and
- `OTEL_SERVICE_NAME` is set so spans are attributed to a service.
