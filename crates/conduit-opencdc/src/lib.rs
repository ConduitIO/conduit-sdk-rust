//! OpenCDC records for Conduit plugins written in Rust.
//!
//! A [`Record`] is one change event: a [`Position`] that identifies it in the
//! source, an [`Operation`], [`Metadata`], an optional key and a [`Change`]
//! with optional `before` and `after` [`Data`]. Data is either raw bytes or
//! [`StructuredData`], a map from field name to [`Value`].
//!
//! # Lossless values
//!
//! Records cross the wire as `opencdc.v2.Record` (connector protocol v3). Its
//! value kinds keep `int64`, `uint64`, `double`, `bytes` and `decimal`
//! distinct, and so does [`Value`]: an `i64` beyond ±2^53 arrives as the same
//! `i64`, never as a rounded `f64`, and a decimal keeps its exact string form.
//!
//! # Conversion is total or fails
//!
//! Converting from the wire ([`Record::from_proto`]) either reproduces every
//! value exactly or returns a [`DecodeError`]. A value with no kind set, a kind
//! this version does not know, or an unspecified operation is an error, never a
//! default (data integrity invariant 6: schema handling never silently mangles
//! data). Converting to the wire ([`Record::into_proto`]) cannot fail.
//!
//! Error messages never contain record data: struct field names are record
//! data, so a decode error names the depth and list indices of a bad value but
//! not its keys.

use std::collections::BTreeMap;
use std::fmt;

use conduit_protocol::opencdc::v2 as pb;

/// Identifies a record in its source and tells the source where to resume.
///
/// Conduit stores the position of the last record it has durably processed
/// and passes it back to the source's `open` after a restart. The bytes are
/// opaque to Conduit; their format belongs to the connector.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(Vec<u8>);

impl Position {
    /// Creates a position from its bytes.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// The position's bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consumes the position and returns its bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Whether the position has no bytes. Conduit sends an empty position to
    /// `open` when the connector has never acknowledged a record.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match std::str::from_utf8(&self.0) {
            Ok(s) => write!(f, "Position({s:?})"),
            Err(_) => write!(f, "Position({:02x?})", self.0),
        }
    }
}

impl From<Vec<u8>> for Position {
    fn from(v: Vec<u8>) -> Self {
        Self(v)
    }
}

impl From<&[u8]> for Position {
    fn from(v: &[u8]) -> Self {
        Self(v.to_vec())
    }
}

impl From<&str> for Position {
    fn from(v: &str) -> Self {
        Self(v.as_bytes().to_vec())
    }
}

impl From<String> for Position {
    fn from(v: String) -> Self {
        Self(v.into_bytes())
    }
}

/// What triggered the record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Operation {
    /// A newly created entity.
    Create,
    /// An updated entity.
    Update,
    /// A deleted entity.
    Delete,
    /// A previously existing entity, read as part of a snapshot.
    Snapshot,
}

impl Operation {
    fn to_proto(self) -> pb::Operation {
        match self {
            Operation::Create => pb::Operation::Create,
            Operation::Update => pb::Operation::Update,
            Operation::Delete => pb::Operation::Delete,
            Operation::Snapshot => pb::Operation::Snapshot,
        }
    }

    fn from_proto(v: i32) -> Result<Self, DecodeError> {
        match pb::Operation::try_from(v) {
            Ok(pb::Operation::Create) => Ok(Operation::Create),
            Ok(pb::Operation::Update) => Ok(Operation::Update),
            Ok(pb::Operation::Delete) => Ok(Operation::Delete),
            Ok(pb::Operation::Snapshot) => Ok(Operation::Snapshot),
            Ok(pb::Operation::Unspecified) => Err(DecodeError::UnspecifiedOperation),
            Err(_) => Err(DecodeError::UnknownOperation(v)),
        }
    }
}

/// Optional string metadata attached to a record (`opencdc.readAt`,
/// `opencdc.collection`, connector-specific keys, ...).
pub type Metadata = BTreeMap<String, String>;

/// A map from field name to value.
pub type StructuredData = BTreeMap<String, Value>;

/// A record key or payload: raw bytes or structured data.
#[derive(Clone, Debug, PartialEq)]
pub enum Data {
    /// Unstructured bytes. An empty `Raw` is distinct from no data at all.
    Raw(Vec<u8>),
    /// A map from field name to value.
    Structured(StructuredData),
}

/// A structured value. Every wire kind of `opencdc.v2.Value` has its own
/// variant, so a value read from the wire is written back unchanged.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    /// The null value.
    Null,
    /// A boolean.
    Bool(bool),
    /// An IEEE 754 double. NaN and the infinities are valid.
    Double(f64),
    /// A UTF-8 string.
    String(String),
    /// A signed 64-bit integer.
    Int64(i64),
    /// An unsigned 64-bit integer.
    Uint64(u64),
    /// Arbitrary bytes.
    Bytes(Vec<u8>),
    /// A list of values.
    List(Vec<Value>),
    /// A nested map from field name to value.
    Struct(BTreeMap<String, Value>),
    /// A decimal number in its exact string form. It is never parsed through a
    /// float, so it keeps its precision and scale.
    Decimal(String),
}

/// The data before and after the operation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Change {
    /// The data before the operation, if the source knows it.
    pub before: Option<Data>,
    /// The data after the operation; `None` for a delete.
    pub after: Option<Data>,
}

/// One change event related to one entity.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    /// Identifies the record in the source; see [`Position`].
    pub position: Position,
    /// What triggered the record.
    pub operation: Operation,
    /// Optional metadata.
    pub metadata: Metadata,
    /// The key of the entity, if it has one.
    pub key: Option<Data>,
    /// The data before and after the operation.
    pub payload: Change,
}

impl Record {
    /// A record with operation [`Operation::Create`] and `after` set.
    pub fn create(position: impl Into<Position>, key: Option<Data>, after: Data) -> Self {
        Self::with(position, Operation::Create, key, None, Some(after))
    }

    /// A record with operation [`Operation::Snapshot`] and `after` set.
    pub fn snapshot(position: impl Into<Position>, key: Option<Data>, after: Data) -> Self {
        Self::with(position, Operation::Snapshot, key, None, Some(after))
    }

    /// A record with operation [`Operation::Update`].
    pub fn update(
        position: impl Into<Position>,
        key: Option<Data>,
        before: Option<Data>,
        after: Data,
    ) -> Self {
        Self::with(position, Operation::Update, key, before, Some(after))
    }

    /// A record with operation [`Operation::Delete`] and no `after`.
    pub fn delete(position: impl Into<Position>, key: Option<Data>, before: Option<Data>) -> Self {
        Self::with(position, Operation::Delete, key, before, None)
    }

    fn with(
        position: impl Into<Position>,
        operation: Operation,
        key: Option<Data>,
        before: Option<Data>,
        after: Option<Data>,
    ) -> Self {
        Self {
            position: position.into(),
            operation,
            metadata: Metadata::new(),
            key,
            payload: Change { before, after },
        }
    }

    /// Converts a wire record. Fails, rather than guessing, on an unspecified
    /// or unknown operation and on a value without a known kind.
    pub fn from_proto(p: pb::Record) -> Result<Self, DecodeError> {
        let operation = Operation::from_proto(p.operation)?;
        let key = data_from_proto(p.key).map_err(|e| e.at("key"))?;
        let payload = match p.payload {
            None => Change::default(),
            Some(c) => Change {
                before: data_from_proto(c.before).map_err(|e| e.at("payload.before"))?,
                after: data_from_proto(c.after).map_err(|e| e.at("payload.after"))?,
            },
        };
        Ok(Self {
            position: Position(p.position),
            operation,
            metadata: p.metadata,
            key,
            payload,
        })
    }

    /// Converts the record to its wire form. The payload is always present on
    /// the wire, as the Go SDK writes it.
    pub fn into_proto(self) -> pb::Record {
        pb::Record {
            position: self.position.0,
            operation: self.operation.to_proto() as i32,
            metadata: self.metadata,
            key: self.key.map(data_to_proto),
            payload: Some(pb::Change {
                before: self.payload.before.map(data_to_proto),
                after: self.payload.after.map(data_to_proto),
            }),
        }
    }
}

/// Why a wire record could not be converted. None of the messages contain
/// record data.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The record's operation is `OPERATION_UNSPECIFIED`.
    #[error("record operation is unspecified")]
    UnspecifiedOperation,
    /// The record's operation is a number this version does not know.
    #[error("record operation {0} is unknown")]
    UnknownOperation(i32),
    /// A value has no kind set, or a kind this version does not know (a newer
    /// protocol may add kinds; they are refused, not guessed).
    #[error("{at}: value has no known kind")]
    UnknownValueKind {
        /// Where the value is: the record field, then list indices and struct
        /// depth (never struct keys, which are record data).
        at: String,
    },
    /// A null value carries a `NullValue` number other than `NULL_VALUE`.
    #[error("{at}: null value {value} is unknown")]
    UnknownNullValue {
        /// Where the value is, as for [`DecodeError::UnknownValueKind`].
        at: String,
        /// The number on the wire.
        value: i32,
    },
}

impl DecodeError {
    fn at(self, prefix: &str) -> Self {
        let join = |at: String| {
            if at.is_empty() {
                prefix.to_string()
            } else {
                format!("{prefix}{at}")
            }
        };
        match self {
            DecodeError::UnknownValueKind { at } => DecodeError::UnknownValueKind { at: join(at) },
            DecodeError::UnknownNullValue { at, value } => DecodeError::UnknownNullValue {
                at: join(at),
                value,
            },
            other => other,
        }
    }
}

fn data_from_proto(d: Option<pb::Data>) -> Result<Option<Data>, DecodeError> {
    let Some(d) = d else { return Ok(None) };
    match d.data {
        // A Data message with nothing set is how an absent key decodes in Go
        // too (dataFromProtoV2 returns nil for it).
        None => Ok(None),
        Some(pb::data::Data::RawData(b)) => Ok(Some(Data::Raw(b))),
        Some(pb::data::Data::StructuredData(s)) => {
            Ok(Some(Data::Structured(struct_from_proto(s)?)))
        }
    }
}

fn struct_from_proto(s: pb::Struct) -> Result<BTreeMap<String, Value>, DecodeError> {
    let mut out = BTreeMap::new();
    for (k, v) in s.fields {
        // The key is record data: name the depth, not the key.
        let v = value_from_proto(v).map_err(|e| e.at(".{field}"))?;
        out.insert(k, v);
    }
    Ok(out)
}

fn value_from_proto(v: pb::Value) -> Result<Value, DecodeError> {
    use pb::value::Kind;
    let Some(kind) = v.kind else {
        return Err(DecodeError::UnknownValueKind { at: String::new() });
    };
    Ok(match kind {
        Kind::Null(n) => {
            if n != prost_types::NullValue::NullValue as i32 {
                return Err(DecodeError::UnknownNullValue {
                    at: String::new(),
                    value: n,
                });
            }
            Value::Null
        }
        Kind::Bool(b) => Value::Bool(b),
        Kind::Double(d) => Value::Double(d),
        Kind::String(s) => Value::String(s),
        Kind::Int64(i) => Value::Int64(i),
        Kind::Uint64(u) => Value::Uint64(u),
        Kind::Bytes(b) => Value::Bytes(b),
        Kind::List(l) => {
            let mut items = Vec::with_capacity(l.items.len());
            for (i, item) in l.items.into_iter().enumerate() {
                items.push(value_from_proto(item).map_err(|e| e.at(&format!("[{i}]")))?);
            }
            Value::List(items)
        }
        Kind::Struct(s) => Value::Struct(struct_from_proto(s)?),
        Kind::Decimal(d) => Value::Decimal(d),
    })
}

fn data_to_proto(d: Data) -> pb::Data {
    pb::Data {
        data: Some(match d {
            Data::Raw(b) => pb::data::Data::RawData(b),
            Data::Structured(s) => pb::data::Data::StructuredData(struct_to_proto(s)),
        }),
    }
}

fn struct_to_proto(s: BTreeMap<String, Value>) -> pb::Struct {
    pb::Struct {
        fields: s.into_iter().map(|(k, v)| (k, value_to_proto(v))).collect(),
    }
}

fn value_to_proto(v: Value) -> pb::Value {
    use pb::value::Kind;
    pb::Value {
        kind: Some(match v {
            Value::Null => Kind::Null(prost_types::NullValue::NullValue as i32),
            Value::Bool(b) => Kind::Bool(b),
            Value::Double(d) => Kind::Double(d),
            Value::String(s) => Kind::String(s),
            Value::Int64(i) => Kind::Int64(i),
            Value::Uint64(u) => Kind::Uint64(u),
            Value::Bytes(b) => Kind::Bytes(b),
            Value::List(l) => Kind::List(pb::List {
                items: l.into_iter().map(value_to_proto).collect(),
            }),
            Value::Struct(s) => Kind::Struct(struct_to_proto(s)),
            Value::Decimal(d) => Kind::Decimal(d),
        }),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
