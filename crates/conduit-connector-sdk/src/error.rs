//! Errors connector code returns, and how the SDK reports errors to Conduit.
//!
//! Every error the SDK sends is a gRPC status whose message starts with a
//! stable reason (`plugin.source.read: ...`) and that carries a
//! `google.rpc.ErrorInfo` detail with domain `conduit` and the same reason.
//! Conduit v0.22 reads the message; the detail is additive and is what the
//! planned `plugin/v1` reason registry will standardise. The reasons in
//! [`reason`] are this SDK's until that registry exists, and will be renamed
//! to match it in a minor release if they differ.

use std::collections::HashMap;
use std::fmt;

use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

use crate::config::{ConfigErrorKind, ConfigErrors};

/// Stable reasons the SDK puts on the errors it sends to Conduit.
pub mod reason {
    /// The configuration has a value of the wrong type or that fails a
    /// validation, or the connector's `new` refused it.
    pub const CONFIG_INVALID: &str = "plugin.config.invalid";
    /// A required parameter is missing or empty.
    pub const CONFIG_MISSING: &str = "plugin.config.missing";
    /// The configuration has a key that is not a parameter.
    pub const CONFIG_UNRECOGNIZED: &str = "plugin.config.unrecognized";
    /// Connector code returned an error from a call other than read, ack or
    /// write (open, teardown, a lifecycle hook).
    pub const CONNECTOR: &str = "plugin.connector";
    /// `SourceReader::read` returned an error. The Run stream ends with it.
    pub const SOURCE_READ: &str = "plugin.source.read";
    /// `SourceAcker::ack` returned an error. The Run stream ends with it.
    pub const SOURCE_ACK: &str = "plugin.source.ack";
    /// Conduit acknowledged a position that is not the next one the source
    /// sent. The SDK refuses to pass it to the connector.
    pub const SOURCE_ACK_UNEXPECTED: &str = "plugin.source.ack_unexpected_position";
    /// `Destination::write` reported more records written than it was given.
    pub const DESTINATION_BATCH_ERROR_INVALID: &str = "plugin.destination.batch_error_invalid";
    /// The destination did not reach the last position before Stop's deadline.
    pub const DESTINATION_STOP_TIMEOUT: &str = "plugin.destination.stop_timeout";
    /// A record from Conduit could not be converted without loss (unknown
    /// value kind, unspecified operation).
    pub const RECORD_INVALID: &str = "plugin.record.invalid";
    /// Connector code panicked. The plugin refuses every later call.
    pub const PANIC: &str = "plugin.panic";
    /// The connector passed `Options` the SDK refuses (for example a
    /// `stop_read_grace` above [`MAX_STOP_READ_GRACE`](crate::MAX_STOP_READ_GRACE)).
    /// The plugin exits at start, before the handshake.
    pub const OPTIONS_INVALID: &str = "plugin.options.invalid";
    /// A call arrived in a state that does not allow it (for example Run
    /// before Open).
    pub const STATE: &str = "plugin.state";
    /// The binary does not implement this side (a source-only connector asked
    /// for a destination).
    pub const UNIMPLEMENTED: &str = "plugin.unimplemented";
}

/// The error type connector code returns.
///
/// Use [`ConnectorError::backoff_retry`] from `SourceReader::read` to say
/// "nothing now, try again later"; it is not an error and the SDK retries with
/// a growing delay. Every other error ends the current operation and is
/// reported to Conduit.
pub struct ConnectorError {
    kind: Kind,
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Other,
    BackoffRetry,
    InvalidConfig,
}

impl ConnectorError {
    /// An error with a message. The message reaches Conduit's logs and API, so
    /// it must not contain record data or secrets.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            kind: Kind::Other,
            message: message.into(),
            source: None,
        }
    }

    /// Wraps another error, keeping it as the source.
    pub fn wrap(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind: Kind::Other,
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// "Nothing to read now, call again later". Only meaningful from
    /// `SourceReader::read`; anywhere else it is reported as an error.
    pub fn backoff_retry() -> Self {
        Self {
            kind: Kind::BackoffRetry,
            message: "backoff retry".to_string(),
            source: None,
        }
    }

    /// The configuration is valid by type but the connector refuses it (two
    /// parameters that conflict, a URL it cannot parse). Return it from
    /// `new`; Conduit reports it as `plugin.config.invalid`.
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self {
            kind: Kind::InvalidConfig,
            message: message.into(),
            source: None,
        }
    }

    /// Whether this is [`ConnectorError::backoff_retry`].
    pub fn is_backoff_retry(&self) -> bool {
        self.kind == Kind::BackoffRetry
    }

    pub(crate) fn is_invalid_config(&self) -> bool {
        self.kind == Kind::InvalidConfig
    }

    /// The message including the chain of sources.
    pub fn full_message(&self) -> String {
        let mut out = self.message.clone();
        let mut src: Option<&(dyn std::error::Error + 'static)> = self
            .source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static));
        while let Some(e) = src {
            out.push_str(": ");
            out.push_str(&e.to_string());
            src = e.source();
        }
        out
    }
}

impl fmt::Debug for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectorError")
            .field("kind", &self.kind)
            .field("message", &self.full_message())
            .finish()
    }
}

impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.full_message())
    }
}

impl std::error::Error for ConnectorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

impl From<std::io::Error> for ConnectorError {
    fn from(e: std::io::Error) -> Self {
        Self::wrap("I/O error", e)
    }
}

/// A failed `Destination::write`: the first `written` records of the batch
/// are durable in the target, the rest are not.
///
/// The SDK acknowledges exactly those `written` records as written and sends
/// `error` as the one acknowledgment of every other record in the batch.
#[derive(Debug)]
pub struct BatchError {
    /// How many records, from the start of the batch, are durably written.
    pub written: usize,
    /// Why the rest were not written.
    pub error: ConnectorError,
}

impl BatchError {
    /// None of the batch was written.
    pub fn none_written(error: ConnectorError) -> Self {
        Self { written: 0, error }
    }
}

impl From<ConnectorError> for BatchError {
    fn from(error: ConnectorError) -> Self {
        Self::none_written(error)
    }
}

impl From<std::io::Error> for BatchError {
    fn from(e: std::io::Error) -> Self {
        Self::none_written(e.into())
    }
}

/// Builds the status the SDK sends: the reason leads the message and is
/// repeated in an `ErrorInfo` detail.
pub(crate) fn status(code: Code, reason: &str, message: impl fmt::Display) -> Status {
    status_with(code, reason, message, HashMap::new())
}

pub(crate) fn status_with(
    code: Code,
    reason: &str,
    message: impl fmt::Display,
    metadata: HashMap<String, String>,
) -> Status {
    Status::with_error_details(
        code,
        format!("{reason}: {message}"),
        ErrorDetails::with_error_info(reason, "conduit", metadata),
    )
}

pub(crate) fn connector_status(reason: &str, e: &ConnectorError) -> Status {
    if e.is_invalid_config() {
        return status(Code::InvalidArgument, reason::CONFIG_INVALID, e);
    }
    status(Code::Unknown, reason, e)
}

pub(crate) fn config_status(errs: &ConfigErrors) -> Status {
    let first = errs.0.first();
    let reason = match first.map(|e| e.kind) {
        Some(ConfigErrorKind::Missing) => reason::CONFIG_MISSING,
        Some(ConfigErrorKind::Unrecognized) => reason::CONFIG_UNRECOGNIZED,
        _ => reason::CONFIG_INVALID,
    };
    let mut md = HashMap::new();
    if let Some(e) = first {
        md.insert("config_path".to_string(), e.key.clone());
    }
    status_with(Code::InvalidArgument, reason, errs, md)
}
