# Cargo feature flags

TxWatch's workspace crates expose a small number of optional Cargo features.
This page documents the full matrix: what each flag does, which crates it
touches, and which combinations are expected to compile and behave
correctly. CI enforces this matrix in the `feature-combinations` job in
`.github/workflows/ci.yml` — if you add or change a feature, update both
this page and that job.

## Matrix

| Feature | Crate(s) | Default | What it does |
|---|---|---|---|
| `metrics` | `txwatch` (cli), `txwatch-poller`, `txwatch-notifier` | off | Enables Prometheus metrics counters/gauges and the optional `/metrics` HTTP endpoint. `txwatch-poller`'s `metrics` feature forwards to `txwatch-notifier/metrics`, and `txwatch` (the `txwatch` binary crate)'s `metrics` feature forwards to `txwatch-poller/metrics`, so enabling it on the binary enables it transitively through the whole delivery path. |
| `schema` | `txwatch-config` | off | Enables `AppConfig::json_schema()` (JSON Schema generation for the config file, used by `txwatch schema`). |

`txwatch-config` also declares `default = []` — no features are on by
default anywhere in the workspace.

## Forwarding chain

```
txwatch (cli) --features metrics
    -> txwatch-poller/metrics
        -> txwatch-notifier/metrics
```

Enabling `metrics` at any point in this chain only affects that crate and
everything below it; enabling it purely on `txwatch-notifier` or
`txwatch-poller` directly (e.g. for a library consumer that embeds the
poller without the CLI) does not require going through the `txwatch` crate.

## Independence of `schema` from `metrics`

`schema` lives entirely in `txwatch-config` and does not depend on, or get
depended on by, `metrics`. The crate's own `Cargo.toml` documents this
constraint explicitly: schema generation must compile and emit
byte-identical output whether or not any other optional feature is enabled,
since the JSON Schema describes the config file format, not the runtime
binary's compiled-in capabilities. This is why `schema` is checked both
alone and together with `metrics` in the feature-combination job below —
the two must never interact.

## Combinations CI checks

The `feature-combinations` job in `.github/workflows/ci.yml` runs
`cargo check --all-targets` for each of:

1. No features (workspace defaults).
2. `metrics` only, checked against the `txwatch` binary crate (so the full
   forwarding chain above is exercised).
3. `schema` only, checked against `txwatch-config`.
4. `schema` and `metrics` together, to confirm they really are independent
   and don't fail to compile when combined.
5. `--all-features` across the whole workspace.

This catches the two classes of bug a feature matrix is meant to catch:
a feature that silently depends on another one being enabled, and a
feature that only compiles in isolation but breaks once something else is
turned on alongside it.
