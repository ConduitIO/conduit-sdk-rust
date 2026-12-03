//! `#[derive(Config)]` and validation, checked against the Go SDK's rules
//! (`conduit-commons` `config.Config.Validate`).
#![allow(clippy::unwrap_used, missing_docs)]

use std::time::Duration;

use conduit_connector_sdk::Config;
use conduit_connector_sdk::config::{
    ConfigErrorKind, ConfigMap, Parameter, ParameterKind, Validation, parse,
};

#[derive(Config, Debug)]
struct Cfg {
    /// The table to read.
    #[config(required)]
    table: String,
    /// Rows per query.
    #[config(default = "100", greater_than = 0, less_than = 10001)]
    batch_size: u32,
    #[config(
        name = "poll.interval",
        default = "1s",
        description = "How often to poll."
    )]
    poll_interval: Duration,
    #[config(inclusion = "snapshot,cdc")]
    mode: Option<String>,
    ratio: f64,
    verbose: bool,
}

fn map(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn parameters_describe_every_field() {
    let p = <Cfg as conduit_connector_sdk::config::Config>::parameters();
    let names: Vec<&str> = p.iter().map(|p| p.name).collect();
    assert_eq!(
        names,
        [
            "table",
            "batch_size",
            "poll.interval",
            "mode",
            "ratio",
            "verbose"
        ]
    );
    assert_eq!(
        p[0],
        Parameter {
            name: "table",
            description: "The table to read.",
            default: None,
            kind: ParameterKind::String,
            validations: vec![Validation::Required],
        }
    );
    assert_eq!(p[1].kind, ParameterKind::Int);
    assert_eq!(p[1].default, Some("100"));
    assert_eq!(
        p[1].validations,
        [Validation::GreaterThan(0.0), Validation::LessThan(10001.0)]
    );
    assert_eq!(p[2].kind, ParameterKind::Duration);
    assert_eq!(p[2].description, "How often to poll.");
    assert_eq!(p[3].kind, ParameterKind::String);
    assert_eq!(p[4].kind, ParameterKind::Float);
    assert_eq!(p[5].kind, ParameterKind::Bool);
}

#[test]
fn defaults_apply_to_missing_and_empty_keys() {
    let c: Cfg = parse(&map(&[("table", " users "), ("batch_size", "  ")])).unwrap();
    assert_eq!(c.table, "users");
    assert_eq!(c.batch_size, 100);
    assert_eq!(c.poll_interval, Duration::from_secs(1));
    assert_eq!(c.mode, None);
    assert_eq!(c.ratio, 0.0);
    assert!(!c.verbose);
}

#[test]
fn every_problem_is_reported_with_its_key() {
    let errs = parse::<Cfg>(&map(&[
        ("batch_size", "0"),
        ("mode", "full"),
        ("tabel", "users"),
    ]))
    .unwrap_err();
    let got: Vec<(&str, ConfigErrorKind)> =
        errs.0.iter().map(|e| (e.key.as_str(), e.kind)).collect();
    assert_eq!(
        got,
        [
            ("batch_size", ConfigErrorKind::Invalid),
            ("mode", ConfigErrorKind::Invalid),
            ("tabel", ConfigErrorKind::Unrecognized),
            ("table", ConfigErrorKind::Missing),
        ]
    );
}

#[test]
fn values_never_appear_in_errors() {
    let errs = parse::<Cfg>(&map(&[("table", "t"), ("ratio", "s3cr3t-value")])).unwrap_err();
    assert_eq!(errs.0[0].key, "ratio");
    assert!(!errs.to_string().contains("s3cr3t-value"), "{errs}");
}

#[test]
fn types_are_checked() {
    for (key, value) in [
        ("batch_size", "ten"),
        ("poll.interval", "10"),
        ("verbose", "yes"),
    ] {
        let errs = parse::<Cfg>(&map(&[("table", "t"), (key, value)])).unwrap_err();
        assert_eq!(errs.0[0].key, key);
        assert_eq!(errs.0[0].kind, ConfigErrorKind::Invalid);
    }
}
