//! Connector configuration: the parameter specification Conduit shows and
//! validates against, and the typed struct a connector receives.
//!
//! Derive [`Config`](macro@crate::Config) on a struct; each field is one
//! parameter. Validation follows the Go SDK (`conduit-commons` `config`):
//! keys and values are trimmed, a missing or empty key takes its default, a
//! key that is not a parameter is refused, `required` refuses an empty value,
//! and an empty optional value is valid for every type.

use std::collections::BTreeMap;
use std::time::Duration;

use conduit_protocol::config::v1 as pb;

/// The raw configuration Conduit sends: parameter key to string value.
pub type ConfigMap = BTreeMap<String, String>;

/// A typed connector configuration. Derive it with
/// [`#[derive(Config)]`](macro@crate::Config) rather than implementing it.
pub trait Config: Sized + Send + 'static {
    /// The parameters, in declaration order.
    fn parameters() -> Vec<Parameter>;

    /// Builds the struct from validated values. Called by [`parse`] after
    /// defaults and validations were applied.
    fn from_values(values: &mut Values) -> Result<Self, ConfigError>;
}

/// No parameters. The `Config` of [`NoSource`](crate::NoSource) and
/// [`NoDestination`](crate::NoDestination), and of connectors that take none.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoConfig;

impl Config for NoConfig {
    fn parameters() -> Vec<Parameter> {
        Vec::new()
    }

    fn from_values(_: &mut Values) -> Result<Self, ConfigError> {
        Ok(NoConfig)
    }
}

/// One parameter in the connector specification.
#[derive(Debug, Clone, PartialEq)]
pub struct Parameter {
    /// The configuration key.
    pub name: &'static str,
    /// What the parameter does.
    pub description: &'static str,
    /// Applied when the key is missing or empty.
    pub default: Option<&'static str>,
    /// The value's type, as Conduit validates and documents it.
    pub kind: ParameterKind,
    /// Checks applied to the value.
    pub validations: Vec<Validation>,
}

/// The type of a parameter value (`config.v1.Parameter.Type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParameterKind {
    /// Any string.
    String,
    /// An integer.
    Int,
    /// A floating point number.
    Float,
    /// `true` or `false` (also `1`, `t`, `T`, `TRUE`, `True` and their opposites).
    Bool,
    /// A path to a file.
    File,
    /// A Go-style duration such as `1.5s`, `300ms` or `2h45m`.
    Duration,
}

/// A check on a parameter value (`config.v1.Validation`).
#[derive(Debug, Clone, PartialEq)]
pub enum Validation {
    /// The value must be present and not empty.
    Required,
    /// The value must be a number greater than this.
    GreaterThan(f64),
    /// The value must be a number less than this.
    LessThan(f64),
    /// The value must be one of this comma-separated list.
    Inclusion(&'static str),
    /// The value must not be one of this comma-separated list.
    Exclusion(&'static str),
}

/// A parameter value type. Implemented for `String`, the integer and float
/// types, `bool`, [`Duration`] and `Option` of any of them.
pub trait FromConfigValue: Sized {
    /// The parameter type shown in the specification.
    const KIND: ParameterKind;

    /// Parses a value. `None` means the key was missing or empty after
    /// defaults: optional types return `None`, others their zero value (as
    /// the Go SDK decodes an empty value).
    fn from_config_value(value: Option<&str>) -> Result<Self, String>;
}

impl FromConfigValue for String {
    const KIND: ParameterKind = ParameterKind::String;
    fn from_config_value(value: Option<&str>) -> Result<Self, String> {
        Ok(value.unwrap_or_default().to_string())
    }
}

macro_rules! numeric {
    ($kind:ident, $what:literal, $($t:ty),*) => {$(
        impl FromConfigValue for $t {
            const KIND: ParameterKind = ParameterKind::$kind;
            fn from_config_value(value: Option<&str>) -> Result<Self, String> {
                match value {
                    None => Ok(<$t>::default()),
                    Some(v) => v.parse::<$t>().map_err(|e| format!("value is not {}: {e}", $what)),
                }
            }
        }
    )*};
}
numeric!(
    Int,
    "an integer",
    i8,
    i16,
    i32,
    i64,
    isize,
    u8,
    u16,
    u32,
    u64,
    usize
);
numeric!(Float, "a float", f32, f64);

impl FromConfigValue for bool {
    const KIND: ParameterKind = ParameterKind::Bool;
    fn from_config_value(value: Option<&str>) -> Result<Self, String> {
        match value {
            None => Ok(false),
            Some("1" | "t" | "T" | "TRUE" | "true" | "True") => Ok(true),
            Some("0" | "f" | "F" | "FALSE" | "false" | "False") => Ok(false),
            Some(_) => Err("value is not a boolean".to_string()),
        }
    }
}

impl FromConfigValue for Duration {
    const KIND: ParameterKind = ParameterKind::Duration;
    fn from_config_value(value: Option<&str>) -> Result<Self, String> {
        match value {
            None => Ok(Duration::ZERO),
            Some(v) => parse_duration(v),
        }
    }
}

impl<T: FromConfigValue> FromConfigValue for Option<T> {
    const KIND: ParameterKind = T::KIND;
    fn from_config_value(value: Option<&str>) -> Result<Self, String> {
        match value {
            None => Ok(None),
            Some(v) => T::from_config_value(Some(v)).map(Some),
        }
    }
}

/// Parses a Go duration string (`time.ParseDuration`): a sequence of decimal
/// numbers with a unit each (`ns`, `us`, `µs`, `ms`, `s`, `m`, `h`), such as
/// `1h30m` or `1.5s`. Negative durations are refused.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let err = || format!("value {s:?} is not a duration (examples: 300ms, 1.5s, 2h45m)");
    if s == "0" {
        return Ok(Duration::ZERO);
    }
    let rest = s.strip_prefix('+').unwrap_or(s);
    if rest.starts_with('-') {
        return Err("negative durations are not supported".to_string());
    }
    if rest.is_empty() {
        return Err(err());
    }
    let mut total = 0f64;
    let mut rest = rest;
    while !rest.is_empty() {
        let num_len = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .ok_or_else(err)?;
        if num_len == 0 {
            return Err(err());
        }
        let num: f64 = rest[..num_len].parse().map_err(|_| err())?;
        rest = &rest[num_len..];
        let unit_len = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let nanos_per_unit = match &rest[..unit_len] {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            _ => return Err(err()),
        };
        total += num * nanos_per_unit;
        rest = &rest[unit_len..];
    }
    if !total.is_finite() || total > u64::MAX as f64 {
        return Err(err());
    }
    Ok(Duration::from_nanos(total.round() as u64))
}

/// Validated values, consumed field by field by the derived
/// [`Config::from_values`].
#[derive(Debug)]
pub struct Values {
    map: ConfigMap,
}

impl Values {
    /// Parses the value of `key` as `T`.
    pub fn take<T: FromConfigValue>(&mut self, key: &str) -> Result<T, ConfigError> {
        let v = self.map.remove(key).filter(|v| !v.is_empty());
        T::from_config_value(v.as_deref()).map_err(|message| ConfigError {
            kind: ConfigErrorKind::Invalid,
            key: key.to_string(),
            message,
        })
    }
}

/// What is wrong with a configuration value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigErrorKind {
    /// A required parameter is missing or empty.
    Missing,
    /// The key is not a parameter of this connector.
    Unrecognized,
    /// The value has the wrong type or fails a validation.
    Invalid,
}

/// A configuration error for one key. Values are never included in the
/// message, because a value may be a secret.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{key:?}: {message}")]
pub struct ConfigError {
    /// What kind of problem it is.
    pub kind: ConfigErrorKind,
    /// The configuration key (the failing config path).
    pub key: String,
    /// What is wrong and how to fix it.
    pub message: String,
}

/// Every problem found in one configuration, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigErrors(pub Vec<ConfigError>);

impl std::fmt::Display for ConfigErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts: Vec<String> = self.0.iter().map(ToString::to_string).collect();
        write!(f, "invalid configuration: {}", parts.join("; "))
    }
}

impl std::error::Error for ConfigErrors {}

/// Validates `raw` against `C`'s parameters and builds `C`.
///
/// Every problem is reported, not only the first. The values themselves are
/// never part of an error message.
pub fn parse<C: Config>(raw: &ConfigMap) -> Result<C, ConfigErrors> {
    let params = C::parameters();
    let mut map: ConfigMap = raw
        .iter()
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect();

    let mut errors = Vec::new();
    for key in map.keys() {
        if !params.iter().any(|p| p.name == key) {
            errors.push(ConfigError {
                kind: ConfigErrorKind::Unrecognized,
                key: key.clone(),
                message: "not a parameter of this connector; check the spelling against the connector's specification"
                    .to_string(),
            });
        }
    }

    for p in &params {
        let empty = map.get(p.name).is_none_or(String::is_empty);
        if empty && let Some(d) = p.default {
            map.insert(p.name.to_string(), d.to_string());
        }
        let value = map.get(p.name).map(String::as_str).unwrap_or("");
        for v in &p.validations {
            if let Err((kind, message)) = check(v, value) {
                errors.push(ConfigError {
                    kind,
                    key: p.name.to_string(),
                    message,
                });
            }
        }
    }
    if !errors.is_empty() {
        errors.sort_by(|a, b| a.key.cmp(&b.key));
        return Err(ConfigErrors(errors));
    }

    C::from_values(&mut Values { map }).map_err(|e| ConfigErrors(vec![e]))
}

fn check(v: &Validation, value: &str) -> Result<(), (ConfigErrorKind, String)> {
    let invalid = |m: String| Err((ConfigErrorKind::Invalid, m));
    match v {
        Validation::Required if value.is_empty() => Err((
            ConfigErrorKind::Missing,
            "required parameter is not provided".to_string(),
        )),
        Validation::Required => Ok(()),
        // An empty optional value is valid for every other validation.
        _ if value.is_empty() => Ok(()),
        Validation::GreaterThan(n) => match value.parse::<f64>() {
            Ok(x) if x > *n => Ok(()),
            Ok(_) => invalid(format!("value must be greater than {n}")),
            Err(_) => invalid("value is not a number".to_string()),
        },
        Validation::LessThan(n) => match value.parse::<f64>() {
            Ok(x) if x < *n => Ok(()),
            Ok(_) => invalid(format!("value must be less than {n}")),
            Err(_) => invalid("value is not a number".to_string()),
        },
        Validation::Inclusion(list) => {
            if list.split(',').any(|o| o == value) {
                Ok(())
            } else {
                invalid(format!("value must be one of [{list}]"))
            }
        }
        Validation::Exclusion(list) => {
            if list.split(',').any(|o| o == value) {
                invalid(format!("value must not be one of [{list}]"))
            } else {
                Ok(())
            }
        }
    }
}

pub(crate) fn parameters_to_proto(params: Vec<Parameter>) -> BTreeMap<String, pb::Parameter> {
    params
        .into_iter()
        .map(|p| {
            let kind = match p.kind {
                ParameterKind::String => pb::parameter::Type::String,
                ParameterKind::Int => pb::parameter::Type::Int,
                ParameterKind::Float => pb::parameter::Type::Float,
                ParameterKind::Bool => pb::parameter::Type::Bool,
                ParameterKind::File => pb::parameter::Type::File,
                ParameterKind::Duration => pb::parameter::Type::Duration,
            };
            let validations = p
                .validations
                .iter()
                .map(|v| {
                    let (t, value) = match v {
                        Validation::Required => (pb::validation::Type::Required, String::new()),
                        Validation::GreaterThan(n) => {
                            (pb::validation::Type::GreaterThan, n.to_string())
                        }
                        Validation::LessThan(n) => (pb::validation::Type::LessThan, n.to_string()),
                        Validation::Inclusion(l) => {
                            (pb::validation::Type::Inclusion, (*l).to_string())
                        }
                        Validation::Exclusion(l) => {
                            (pb::validation::Type::Exclusion, (*l).to_string())
                        }
                    };
                    pb::Validation {
                        r#type: t as i32,
                        value,
                    }
                })
                .collect();
            (
                p.name.to_string(),
                pb::Parameter {
                    default: p.default.unwrap_or_default().to_string(),
                    description: p.description.to_string(),
                    r#type: kind as i32,
                    validations,
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_parse_like_go() {
        let ok = [
            ("0", Duration::ZERO),
            ("300ms", Duration::from_millis(300)),
            ("1.5s", Duration::from_millis(1500)),
            ("2h45m", Duration::from_secs(2 * 3600 + 45 * 60)),
            ("1us", Duration::from_micros(1)),
            ("1µs", Duration::from_micros(1)),
            ("+5s", Duration::from_secs(5)),
        ];
        for (s, want) in ok {
            assert_eq!(parse_duration(s), Ok(want), "{s}");
        }
        for s in ["", "5", "s", "1x", "-1s", "1.s.", "1h-2m"] {
            assert!(parse_duration(s).is_err(), "{s} should fail");
        }
    }

    #[test]
    fn bools_parse_like_go() {
        for s in ["1", "t", "T", "TRUE", "true", "True"] {
            assert_eq!(bool::from_config_value(Some(s)), Ok(true));
        }
        for s in ["0", "f", "F", "FALSE", "false", "False"] {
            assert_eq!(bool::from_config_value(Some(s)), Ok(false));
        }
        assert!(bool::from_config_value(Some("yes")).is_err());
    }
}
