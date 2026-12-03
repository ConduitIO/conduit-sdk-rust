//! Logs to stderr as JSON lines in the shape go-plugin parses.
//!
//! Conduit reads a plugin's stderr through go-plugin, which decodes each line
//! as JSON with `@level`, `@message` and an optional `@timestamp`
//! (`go-plugin` v1.8.0 `log_entry.go`), and passes the other keys on as
//! fields. The Go SDK writes the same keys (`conduit-connector-sdk`
//! `logger.go`). No `@timestamp` is written: go-plugin requires one exact
//! format for it and Conduit stamps the entry itself.

use std::io::Write;

use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::{Context, SubscriberExt};

struct JsonLines;

struct Fields(Map<String, Value>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.insert(field, Value::String(format!("{value:?}")));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, Value::String(value.to_string()));
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, Value::from(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, Value::from(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, Value::from(value));
    }
}

impl Fields {
    fn insert(&mut self, field: &Field, value: Value) {
        let key = if field.name() == "message" {
            "@message"
        } else {
            field.name()
        };
        self.0.insert(key.to_string(), value);
    }
}

impl<S: Subscriber> Layer<S> for JsonLines {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let level = match *event.metadata().level() {
            Level::TRACE => "trace",
            Level::DEBUG => "debug",
            Level::INFO => "info",
            Level::WARN => "warn",
            Level::ERROR => "error",
        };
        let mut f = Fields(Map::new());
        f.0.insert("@level".into(), Value::from(level));
        f.0.insert("@module".into(), Value::from(event.metadata().target()));
        event.record(&mut f);
        f.0.entry("@message").or_insert_with(|| Value::from(""));
        let mut line = Value::Object(f.0).to_string();
        line.push('\n');
        // One write per line so concurrent events do not interleave.
        let _ = std::io::stderr().lock().write_all(line.as_bytes());
    }
}

/// The level Conduit asks for in `CONDUIT_CONNECTOR_LOG_LEVEL`; trace when
/// unset or unknown, as in the Go SDK, and Conduit filters by its own level.
fn level_from_env() -> LevelFilter {
    match std::env::var("CONDUIT_CONNECTOR_LOG_LEVEL")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "debug" => LevelFilter::DEBUG,
        "info" => LevelFilter::INFO,
        "warn" => LevelFilter::WARN,
        "error" => LevelFilter::ERROR,
        _ => LevelFilter::TRACE,
    }
}

/// Installs the stderr JSON logger as the global `tracing` subscriber, unless
/// the connector installed its own first.
pub(crate) fn init() {
    // The transport crates log every frame at trace; keep them to warnings so
    // a trace-level connector log stays readable.
    let filter = Targets::new()
        .with_default(level_from_env())
        .with_target("h2", LevelFilter::WARN)
        .with_target("hyper", LevelFilter::WARN)
        .with_target("hyper_util", LevelFilter::WARN)
        .with_target("tonic", LevelFilter::WARN)
        .with_target("tower", LevelFilter::WARN);
    let subscriber = tracing_subscriber::registry().with(JsonLines.with_filter(filter));
    let _ = tracing::subscriber::set_global_default(subscriber);
}
