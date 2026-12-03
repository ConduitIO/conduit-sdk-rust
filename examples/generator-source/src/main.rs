//! A source that generates numbered records.
//!
//! Record `n` has position `n` (as decimal text), key `n` and a structured
//! payload with `id` (int64) and `big` (uint64 above 2^53, to show values stay
//! exact). After a restart it resumes at the record after the position Conduit
//! stored, so a pipeline that is killed and restarted delivers every record at
//! least once.

use std::collections::BTreeMap;
use std::process::ExitCode;

use conduit_connector_sdk::{
    Config, ConnectorError, Data, Position, Record, Source, SourceAcker, SourceReader,
    Specification, Value, serve_source,
};

/// Configuration of the generator.
#[derive(Config)]
struct GeneratorConfig {
    /// How many records to generate in total; 0 means no limit.
    #[config(default = "100")]
    records: u64,
}

struct Generator {
    limit: Option<u64>,
}

struct Reader {
    next: u64,
    limit: Option<u64>,
}

struct Acker {
    last: Option<Position>,
}

impl Source for Generator {
    type Config = GeneratorConfig;
    type Reader = Reader;
    type Acker = Acker;

    fn new(cfg: GeneratorConfig) -> Result<Self, ConnectorError> {
        Ok(Self {
            limit: (cfg.records > 0).then_some(cfg.records),
        })
    }

    async fn open(self, position: Option<Position>) -> Result<(Reader, Acker), ConnectorError> {
        // Resume after the position Conduit stored. A position this connector
        // did not write is an error, never a silent restart from 0.
        let next = match &position {
            None => 0,
            Some(p) => std::str::from_utf8(p.as_bytes())
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| ConnectorError::new("stored position is not a generator position"))?
                .checked_add(1)
                .ok_or_else(|| ConnectorError::new("stored position is the last possible one"))?,
        };
        tracing::info!(next, "generator opened");
        Ok((
            Reader {
                next,
                limit: self.limit,
            },
            Acker { last: position },
        ))
    }
}

impl SourceReader for Reader {
    async fn read(&mut self, max: usize) -> Result<Vec<Record>, ConnectorError> {
        let mut out = Vec::with_capacity(max);
        while out.len() < max && self.limit.is_none_or(|l| self.next < l) {
            let n = self.next;
            let payload = BTreeMap::from([
                ("id".to_string(), Value::Int64(n as i64)),
                ("big".to_string(), Value::Uint64(u64::MAX - n)),
            ]);
            out.push(Record::create(
                n.to_string(),
                Some(Data::Raw(n.to_string().into_bytes())),
                Data::Structured(payload),
            ));
            self.next += 1;
        }
        if out.is_empty() {
            // Done: tell the SDK to wait and ask again.
            return Err(ConnectorError::backoff_retry());
        }
        Ok(out)
    }
}

impl SourceAcker for Acker {
    async fn ack(&mut self, position: Position) -> Result<(), ConnectorError> {
        // A real source would commit the position upstream here (a Kafka
        // offset, a replication slot's LSN). Positions arrive in order.
        self.last = Some(position);
        Ok(())
    }
}

fn main() -> ExitCode {
    serve_source::<Generator>(Specification {
        name: "generator-source-rust".into(),
        summary: "Generates numbered records (Rust SDK example).".into(),
        description: "Example source built with conduit-connector-sdk for Rust.".into(),
        version: format!("v{}", env!("CARGO_PKG_VERSION")),
        author: "Conduit contributors".into(),
    })
}
