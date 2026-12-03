//! A destination that appends each record to a file as one JSON line.
//!
//! `write` returns only after the batch is flushed and `fsync`ed, because the
//! SDK acknowledges the records as soon as `write` returns (invariant 1). A
//! failed write reports nothing written, so the batch is redelivered: the file
//! may then hold a record twice, never miss one.

use std::process::ExitCode;

use conduit_connector_sdk::{
    BatchError, Config, ConnectorError, Data, Destination, Operation, Record, Specification, Value,
    serve_destination,
};
use serde_json::{Map, Value as Json, json};
use tokio::io::AsyncWriteExt;

/// Configuration of the file destination.
#[derive(Config)]
struct FileConfig {
    /// Path of the file records are appended to.
    #[config(required)]
    path: String,
}

struct FileDestination {
    path: String,
    file: Option<tokio::fs::File>,
}

impl Destination for FileDestination {
    type Config = FileConfig;

    fn new(cfg: FileConfig) -> Result<Self, ConnectorError> {
        Ok(Self {
            path: cfg.path,
            file: None,
        })
    }

    async fn open(&mut self) -> Result<(), ConnectorError> {
        let f = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await
            .map_err(|e| ConnectorError::wrap("cannot open the output file", e))?;
        self.file = Some(f);
        Ok(())
    }

    async fn write(&mut self, records: &[Record]) -> Result<(), BatchError> {
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| ConnectorError::new("write before open"))?;
        let mut buf = Vec::new();
        for r in records {
            buf.extend_from_slice(record_json(r).to_string().as_bytes());
            buf.push(b'\n');
        }
        file.write_all(&buf).await?;
        file.flush().await?;
        // Durable before the SDK acknowledges anything.
        file.sync_data().await?;
        Ok(())
    }

    async fn teardown(&mut self) -> Result<(), ConnectorError> {
        if let Some(mut f) = self.file.take() {
            f.flush().await?;
        }
        Ok(())
    }
}

fn record_json(r: &Record) -> Json {
    json!({
        "position": String::from_utf8_lossy(r.position.as_bytes()),
        "operation": match r.operation {
            Operation::Create => "create",
            Operation::Update => "update",
            Operation::Delete => "delete",
            Operation::Snapshot => "snapshot",
        },
        "metadata": r.metadata,
        "key": r.key.as_ref().map(data_json),
        "payload": {
            "before": r.payload.before.as_ref().map(data_json),
            "after": r.payload.after.as_ref().map(data_json),
        },
    })
}

fn data_json(d: &Data) -> Json {
    match d {
        Data::Raw(b) => json!({ "raw": String::from_utf8_lossy(b) }),
        Data::Structured(s) => Json::Object(
            s.iter()
                .map(|(k, v)| (k.clone(), value_json(v)))
                .collect::<Map<_, _>>(),
        ),
    }
}

/// JSON keeps i64 and u64 exact here (serde_json stores them as integers);
/// a decimal is written as its string so it is never rounded.
fn value_json(v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(b) => json!(b),
        Value::Double(d) => {
            serde_json::Number::from_f64(*d).map_or_else(|| json!(d.to_string()), Json::Number)
        }
        Value::String(s) => json!(s),
        Value::Int64(i) => json!(i),
        Value::Uint64(u) => json!(u),
        Value::Bytes(b) => json!(b),
        Value::List(l) => Json::Array(l.iter().map(value_json).collect()),
        Value::Struct(s) => {
            Json::Object(s.iter().map(|(k, v)| (k.clone(), value_json(v))).collect())
        }
        Value::Decimal(d) => json!(d),
    }
}

fn main() -> ExitCode {
    serve_destination::<FileDestination>(Specification {
        name: "file-destination-rust".into(),
        summary: "Appends records to a file as JSON lines (Rust SDK example).".into(),
        description: "Example destination built with conduit-connector-sdk for Rust.".into(),
        version: format!("v{}", env!("CARGO_PKG_VERSION")),
        author: "Conduit contributors".into(),
    })
}
