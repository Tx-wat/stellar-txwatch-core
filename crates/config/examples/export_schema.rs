use txwatch_config::AppConfig;

fn main() -> anyhow::Result<()> {
    // Schema export must be deterministic across feature configurations:
    // the schema is generated from the config crate's own types, which are
    // compiled identically regardless of optional features. Do not gate any
    // part of this example behind optional features.
    let schema = serde_json::to_string_pretty(&AppConfig::json_schema())?;
    println!("{}", schema);
    Ok(())
}
