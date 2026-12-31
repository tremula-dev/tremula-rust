use std::collections::BTreeMap;
use std::fmt;

use crate::error::{Result, TremulaError};

/// Convenience alias for Tremula maps (CBOR major type 5 with text keys).
pub type Map = BTreeMap<String, Value>;

/// A Tremula wire value under the restricted RFC 8949 CBOR profile.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Map(Map),
    /// CBOR Tag 258 mathematical finite set.
    Set(Vec<Value>),
    /// CBOR Tag 0 RFC 3339 UTC timestamp string (e.g. `"2026-01-02T03:04:05Z"`).
    Time(String),
}

impl Value {
    /// Creates an RFC 3339 timestamp value (encoded with CBOR Tag 0).
    pub fn time(rfc3339: impl Into<String>) -> Self {
        Self::Time(rfc3339.into())
    }

    /// Creates a `Value::Time` from Unix epoch seconds (UTC).
    pub fn time_from_unix_secs(secs: i64) -> Self {
        Self::Time(format_unix_rfc3339(secs, 0))
    }

    /// Creates a `Value::Time` from fractional Unix epoch seconds (UTC).
    pub fn time_from_unix_f64(secs: f64) -> Result<Self> {
        if !secs.is_finite() {
            return Err(TremulaError::Protocol(
                "CBOR epoch time must be finite".into(),
            ));
        }
        let whole = secs.floor();
        if whole < (i64::MIN as f64) || whole > (i64::MAX as f64) {
            return Err(TremulaError::Protocol(
                "CBOR epoch time is out of range".into(),
            ));
        }
        let mut s = whole as i64;
        let mut nanos = ((secs - whole) * 1_000_000_000.0).round() as i64;
        if nanos >= 1_000_000_000 {
            s = s
                .checked_add(1)
                .ok_or_else(|| TremulaError::Protocol("CBOR epoch time overflow".into()))?;
            nanos -= 1_000_000_000;
        } else if nanos < 0 {
            s = s
                .checked_sub(1)
                .ok_or_else(|| TremulaError::Protocol("CBOR epoch time overflow".into()))?;
            nanos += 1_000_000_000;
        }
        Ok(Self::Time(format_unix_rfc3339(s, nanos as u32)))
    }

    /// Creates a CBOR Tag 258 Set value.
    pub fn set(items: impl Into<Vec<Value>>) -> Self {
        Self::Set(items.into())
    }

    /// Returns true if this value is `Value::Null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(v) => Some(*v),
            Self::Int(v) => Some(*v as f64),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(a) => Some(a.as_slice()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&Map> {
        match self {
            Self::Map(m) => Some(m),
            _ => None,
        }
    }

    pub fn as_set(&self) -> Option<&[Value]> {
        match self {
            Self::Set(s) => Some(s.as_slice()),
            _ => None,
        }
    }

    pub fn as_time(&self) -> Option<&str> {
        match self {
            Self::Time(t) => Some(t.as_str()),
            _ => None,
        }
    }

    pub fn into_bool(self) -> Result<bool> {
        match self {
            Self::Bool(v) => Ok(v),
            other => Err(unexpected_type("bool", &other)),
        }
    }

    pub fn into_i64(self) -> Result<i64> {
        match self {
            Self::Int(v) => Ok(v),
            other => Err(unexpected_type("int", &other)),
        }
    }

    pub fn into_f64(self) -> Result<f64> {
        match self {
            Self::Float(v) => Ok(v),
            Self::Int(v) => Ok(v as f64),
            other => Err(unexpected_type("float", &other)),
        }
    }

    pub fn into_string(self) -> Result<String> {
        match self {
            Self::String(s) => Ok(s),
            other => Err(unexpected_type("string", &other)),
        }
    }

    pub fn into_bytes(self) -> Result<Vec<u8>> {
        match self {
            Self::Bytes(b) => Ok(b),
            other => Err(unexpected_type("bytes", &other)),
        }
    }

    pub fn into_array(self) -> Result<Vec<Value>> {
        match self {
            Self::Array(a) => Ok(a),
            other => Err(unexpected_type("array", &other)),
        }
    }

    pub fn into_map(self) -> Result<Map> {
        match self {
            Self::Map(m) => Ok(m),
            other => Err(unexpected_type("map", &other)),
        }
    }

    pub fn into_set(self) -> Result<Vec<Value>> {
        match self {
            Self::Set(s) | Self::Array(s) => Ok(s),
            other => Err(unexpected_type("set", &other)),
        }
    }

    pub fn into_time(self) -> Result<String> {
        match self {
            Self::Time(t) => Ok(t),
            other => Err(unexpected_type("time", &other)),
        }
    }

    pub(crate) fn kind_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "bool",
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::String(_) => "string",
            Self::Bytes(_) => "bytes",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
            Self::Set(_) => "set",
            Self::Time(_) => "time",
        }
    }
}

fn unexpected_type(expected: &str, actual: &Value) -> TremulaError {
    TremulaError::Protocol(format!(
        "expected {expected} response, got {}",
        actual.kind_name()
    ))
}

/// Formats Unix seconds + nanoseconds as an RFC 3339 UTC timestamp string.
pub(crate) fn format_unix_rfc3339(secs: i64, nanos: u32) -> String {
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm (proleptic Gregorian calendar).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    if month <= 2 {
        year += 1;
    }

    if nanos == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanos:09}Z")
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(i) => write!(f, "{i}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::String(s) => write!(f, "{s}"),
            Self::Bytes(b) => write!(f, "<{} bytes>", b.len()),
            Self::Array(a) => write!(f, "{a:?}"),
            Self::Map(m) => write!(f, "{m:?}"),
            Self::Set(s) => write!(f, "Set({s:?})"),
            Self::Time(t) => write!(f, "{t}"),
        }
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i16> for Value {
    fn from(v: i16) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i8> for Value {
    fn from(v: i8) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u16> for Value {
    fn from(v: u16) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u8> for Value {
    fn from(v: u8) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<f32> for Value {
    fn from(v: f32) -> Self {
        Self::Float(f64::from(v))
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}

impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Self::Array(v)
    }
}

impl From<Map> for Value {
    fn from(v: Map) -> Self {
        Self::Map(v)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

/// Convenience macro for building a [`Map`] (`BTreeMap<String, Value>`).
#[macro_export]
macro_rules! tremula_map {
    () => {
        $crate::Map::new()
    };
    ($($k:expr => $v:expr),+ $(,)?) => {{
        let mut map = $crate::Map::new();
        $(
            map.insert(($k).into(), ($v).into());
        )+
        map
    }};
}
