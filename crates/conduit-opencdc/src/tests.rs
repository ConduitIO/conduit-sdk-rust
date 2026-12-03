use super::*;
use proptest::prelude::*;
use prost::Message;

fn encode(r: Record) -> Vec<u8> {
    r.into_proto().encode_to_vec()
}

fn decode(b: &[u8]) -> Result<Record, DecodeError> {
    Record::from_proto(pb::Record::decode(b).expect("valid protobuf"))
}

// Value::Double(NaN) != itself, so compare doubles by bits.
fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Double(x), Value::Double(y)) => x.to_bits() == y.to_bits(),
        (Value::List(x), Value::List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| same_value(a, b))
        }
        (Value::Struct(x), Value::Struct(y)) => same_struct(x, y),
        _ => a == b,
    }
}

fn same_struct(x: &BTreeMap<String, Value>, y: &BTreeMap<String, Value>) -> bool {
    x.len() == y.len()
        && x.iter()
            .zip(y)
            .all(|((ka, a), (kb, b))| ka == kb && same_value(a, b))
}

fn same_data(a: &Option<Data>, b: &Option<Data>) -> bool {
    match (a, b) {
        (Some(Data::Structured(x)), Some(Data::Structured(y))) => same_struct(x, y),
        _ => a == b,
    }
}

fn same_record(a: &Record, b: &Record) -> bool {
    a.position == b.position
        && a.operation == b.operation
        && a.metadata == b.metadata
        && same_data(&a.key, &b.key)
        && same_data(&a.payload.before, &b.payload.before)
        && same_data(&a.payload.after, &b.payload.after)
}

fn arb_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<f64>().prop_map(Value::Double),
        ".*".prop_map(Value::String),
        any::<i64>().prop_map(Value::Int64),
        any::<u64>().prop_map(Value::Uint64),
        proptest::collection::vec(any::<u8>(), 0..8).prop_map(Value::Bytes),
        "-?[0-9]{1,40}(\\.[0-9]{1,20})?".prop_map(Value::Decimal),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::List),
            proptest::collection::btree_map(".{0,6}", inner, 0..4).prop_map(Value::Struct),
        ]
    })
}

fn arb_data() -> impl Strategy<Value = Option<Data>> {
    prop_oneof![
        Just(None),
        proptest::collection::vec(any::<u8>(), 0..8).prop_map(|b| Some(Data::Raw(b))),
        proptest::collection::btree_map(".{0,6}", arb_value(), 0..5)
            .prop_map(|s| Some(Data::Structured(s))),
    ]
}

fn arb_record() -> impl Strategy<Value = Record> {
    (
        proptest::collection::vec(any::<u8>(), 0..16),
        prop_oneof![
            Just(Operation::Create),
            Just(Operation::Update),
            Just(Operation::Delete),
            Just(Operation::Snapshot)
        ],
        proptest::collection::btree_map(".{0,6}", ".{0,6}", 0..4),
        arb_data(),
        arb_data(),
        arb_data(),
    )
        .prop_map(
            |(position, operation, metadata, key, before, after)| Record {
                position: Position::new(position),
                operation,
                metadata,
                key,
                payload: Change { before, after },
            },
        )
}

proptest! {
    /// Every record survives Rust -> wire -> Rust unchanged.
    #[test]
    fn record_round_trips(r in arb_record()) {
        let back = decode(&encode(r.clone())).unwrap();
        prop_assert!(same_record(&r, &back), "{r:?} != {back:?}");
    }

    /// Encoding is deterministic: decoding and re-encoding gives the same
    /// bytes, which is what lets the Go vectors below compare bytes.
    #[test]
    fn encoding_is_stable(r in arb_record()) {
        let b = encode(r);
        prop_assert_eq!(encode(decode(&b).unwrap()), b);
    }
}

#[test]
fn integers_beyond_2_pow_53_are_exact() {
    for v in [
        Value::Int64(i64::MIN),
        Value::Int64(i64::MAX),
        Value::Int64((1 << 53) + 1),
        Value::Uint64(u64::MAX),
    ] {
        let r = Record::create(
            "p",
            None,
            Data::Structured(BTreeMap::from([("n".into(), v.clone())])),
        );
        let back = decode(&encode(r)).unwrap();
        let Some(Data::Structured(s)) = back.payload.after else {
            panic!("structured payload expected")
        };
        assert_eq!(s["n"], v);
    }
}

#[test]
fn value_without_kind_is_an_error() {
    let mut p = Record::create(
        "p",
        None,
        Data::Structured(BTreeMap::from([(
            "secret-key".into(),
            Value::List(vec![Value::Null, Value::Null]),
        )])),
    )
    .into_proto();
    // Clear the kind of the second list item.
    if let Some(pb::Change {
        after: Some(pb::Data {
            data: Some(pb::data::Data::StructuredData(s)),
        }),
        ..
    }) = p.payload.as_mut()
        && let Some(pb::value::Kind::List(l)) =
            s.fields.get_mut("secret-key").and_then(|v| v.kind.as_mut())
    {
        l.items[1].kind = None;
    }
    let err = Record::from_proto(p).unwrap_err();
    assert_eq!(
        err,
        DecodeError::UnknownValueKind {
            at: "payload.after.{field}[1]".into()
        }
    );
    // The struct key is record data and must not appear in the message.
    assert!(!err.to_string().contains("secret-key"));
}

#[test]
fn unknown_value_kind_from_a_newer_protocol_is_an_error() {
    // Field 11 is reserved upstream for a future timestamp kind. A Value that
    // sets it decodes with no known kind and must be refused, not read as null.
    let value_with_field_11 = [0x58, 0x01]; // tag 11, varint, value 1
    let v = pb::Value::decode(&value_with_field_11[..]).unwrap();
    assert!(v.kind.is_none());
    let p = pb::Record {
        position: b"p".to_vec(),
        operation: pb::Operation::Create as i32,
        key: Some(pb::Data {
            data: Some(pb::data::Data::StructuredData(pb::Struct {
                fields: BTreeMap::from([("ts".to_string(), v)]),
            })),
        }),
        ..Default::default()
    };
    assert!(matches!(
        Record::from_proto(p),
        Err(DecodeError::UnknownValueKind { .. })
    ));
}

#[test]
fn unspecified_and_unknown_operations_are_errors() {
    let mut p = Record::create("p", None, Data::Raw(vec![])).into_proto();
    p.operation = 0;
    assert_eq!(
        Record::from_proto(p.clone()),
        Err(DecodeError::UnspecifiedOperation)
    );
    p.operation = 9;
    assert_eq!(Record::from_proto(p), Err(DecodeError::UnknownOperation(9)));
}

#[test]
fn empty_raw_is_not_absent() {
    let r = Record::snapshot("p", Some(Data::Raw(vec![])), Data::Raw(vec![]));
    let back = decode(&encode(r.clone())).unwrap();
    assert_eq!(back, r);
}

/// Vectors written by the Go implementation (testdata/vectors/gen). Each must
/// decode to the record Go encoded and re-encode to the same bytes.
#[test]
fn go_vectors() {
    let text = include_str!("../../../testdata/vectors/records.txt");
    let mut seen = 0;
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let (name, hex) = line.split_once(' ').expect("<name> <hex>");
        let bytes = from_hex(hex);
        let rec = decode(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
        let want = expected(name);
        assert!(
            same_record(&rec, &want),
            "{name}: decoded {rec:?}, want {want:?}"
        );
        assert_eq!(
            encode(rec),
            bytes,
            "{name}: re-encoded bytes differ from Go's"
        );
        seen += 1;
    }
    assert_eq!(seen, 4, "every vector is checked");
}

fn from_hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn expected(name: &str) -> Record {
    let s = |pairs: Vec<(&str, Value)>| {
        pairs
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect::<BTreeMap<_, _>>()
    };
    match name {
        "raw_create" => {
            let mut r = Record::create(
                "pos-1",
                Some(Data::Raw(b"k1".to_vec())),
                Data::Raw(b"hello".to_vec()),
            );
            r.metadata = Metadata::from([
                ("opencdc.collection".into(), "users".into()),
                ("a".into(), "1".into()),
                ("b".into(), "2".into()),
            ]);
            r
        }
        "empty_raw_and_nil" => Record {
            position: "pos-2".into(),
            operation: Operation::Snapshot,
            metadata: Metadata::new(),
            key: Some(Data::Raw(vec![])),
            payload: Change::default(),
        },
        "delete_tombstone" => Record::delete(
            vec![0x00, 0xff, 0x10],
            Some(Data::Structured(s(vec![("id", Value::Int64(7))]))),
            Some(Data::Structured(s(vec![("id", Value::Int64(7))]))),
        ),
        "every_kind" => Record::update(
            "pos-3",
            None,
            Some(Data::Raw(b"old".to_vec())),
            Data::Structured(s(vec![
                ("null", Value::Null),
                ("bool", Value::Bool(true)),
                ("double", Value::Double(1.5)),
                // Go's math.NaN() has payload 1; the exact bits survive the wire.
                ("nan", Value::Double(f64::from_bits(0x7FF8_0000_0000_0001))),
                ("inf", Value::Double(f64::NEG_INFINITY)),
                ("string", Value::String("s".into())),
                ("int64", Value::Int64(i64::MIN)),
                ("big", Value::Int64((1 << 53) + 1)),
                ("uint64", Value::Uint64(u64::MAX)),
                ("bytes", Value::Bytes(vec![0, 1, 2])),
                (
                    "list",
                    Value::List(vec![
                        Value::Int64(1),
                        Value::String("two".into()),
                        Value::Null,
                    ]),
                ),
                (
                    "struct",
                    Value::Struct(s(vec![("nested", Value::Uint64(3))])),
                ),
                (
                    "decimal",
                    Value::Decimal("123456789012345678901234567890.000100".into()),
                ),
            ])),
        ),
        other => panic!("no expectation for vector {other}"),
    }
}
