//! Build [Conduit](https://conduit.io) source and destination connectors in
//! Rust.
//!
//! A connector is a standalone binary that Conduit starts and talks to over
//! gRPC, using connector protocol **v3** (Conduit v0.21 or later; v0.22 or
//! later honours the destination's ordered acknowledgments). Implement
//! [`Source`] and/or [`Destination`], derive [`Config`](macro@Config) for
//! each configuration, and call [`serve_source`], [`serve_destination`] or
//! [`serve`] from `main`:
//!
//! ```no_run
//! use conduit_connector_sdk::{
//!     Config, ConnectorError, Position, Record, Data, Source, SourceAcker, SourceReader,
//!     Specification, serve_source,
//! };
//!
//! #[derive(Config)]
//! struct Cfg {
//!     /// How many records to produce.
//!     #[config(default = "10", greater_than = 0)]
//!     count: u64,
//! }
//!
//! struct Counter { count: u64 }
//! struct Reader { next: u64, count: u64 }
//! struct Acker;
//!
//! impl Source for Counter {
//!     type Config = Cfg;
//!     type Reader = Reader;
//!     type Acker = Acker;
//!     fn new(cfg: Cfg) -> Result<Self, ConnectorError> { Ok(Counter { count: cfg.count }) }
//!     async fn open(self, position: Option<Position>) -> Result<(Reader, Acker), ConnectorError> {
//!         // Resume right after the position Conduit stored.
//!         let next = match position {
//!             Some(p) => std::str::from_utf8(p.as_bytes())
//!                 .ok().and_then(|s| s.parse::<u64>().ok())
//!                 .ok_or_else(|| ConnectorError::new("position is not a number"))? + 1,
//!             None => 0,
//!         };
//!         Ok((Reader { next, count: self.count }, Acker))
//!     }
//! }
//!
//! impl SourceReader for Reader {
//!     async fn read(&mut self, max: usize) -> Result<Vec<Record>, ConnectorError> {
//!         let mut out = Vec::new();
//!         while self.next < self.count && out.len() < max {
//!             let n = self.next.to_string();
//!             out.push(Record::create(n.clone(), None, Data::Raw(n.into_bytes())));
//!             self.next += 1;
//!         }
//!         Ok(out) // empty: the SDK backs off and calls again
//!     }
//! }
//!
//! impl SourceAcker for Acker {
//!     async fn ack(&mut self, _position: Position) -> Result<(), ConnectorError> { Ok(()) }
//! }
//!
//! fn main() -> std::process::ExitCode {
//!     serve_source::<Counter>(Specification {
//!         name: "counter".into(),
//!         summary: "Counts.".into(),
//!         version: "v0.1.0".into(),
//!         ..Default::default()
//!     })
//! }
//! ```
//!
//! # Guarantees the SDK keeps
//!
//! These hold for every connector built on the SDK; see [`source`] and
//! [`destination`] for the details.
//!
//! - A destination record is acknowledged only after [`Destination::write`]
//!   returned for it, in receive order, once (the protocol's `ordered_acks`).
//! - A source is acknowledged only with positions it sent, in order, after
//!   Conduit stored them; it resumes from Conduit's stored position.
//! - Stop returns the position of the last record actually sent.
//! - Values keep their exact kind on the wire ([`Value`]); a value the SDK
//!   cannot represent is refused, never coerced.
//! - A panic in connector code becomes a `plugin.panic` error and the plugin
//!   refuses further calls; shutdown finishes within a fixed budget whatever
//!   connector code is doing.
//!
//! What the SDK cannot do for you: resume correctly. After a crash, the next
//! [`Source::open`] receives the last position Conduit stored, and the
//! connector must read everything after it.

pub mod config;
pub mod destination;
pub mod error;
mod guard;
mod log;
mod server;
pub mod source;

pub use conduit_opencdc::{
    Change, Data, DecodeError, Metadata, Operation, Position, Record, StructuredData, Value,
};
pub use conduit_sdk_macros::Config;
pub use config::{Config, ConfigMap};
pub use destination::{Destination, NoDestination};
pub use error::{BatchError, ConnectorError};
pub use guard::{DEFAULT_STOP_READ_GRACE, MAX_STOP_READ_GRACE, Options, OptionsError};
pub use server::{
    Specification, serve, serve_destination, serve_destination_with, serve_source,
    serve_source_with,
};
pub use source::{NoSource, Source, SourceAcker, SourceReader};
