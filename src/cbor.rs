use crate::error::{Result, TremulaError};
use crate::value::{Map, Value};

const MAJOR_UINT: u8 = 0;
const MAJOR_NEGINT: u8 = 1;
const MAJOR_BYTES: u8 = 2;
const MAJOR_TEXT: u8 = 3;
const MAJOR_ARRAY: u8 = 4;
const MAJOR_MAP: u8 = 5;
const MAJOR_TAG: u8 = 6;
const MAJOR_SIMPLE: u8 = 7;

const SIMPLE_FALSE: u8 = 0xf4;
const SIMPLE_TRUE: u8 = 0xf5;
const SIMPLE_NULL: u8 = 0xf6;
const SIMPLE_UNDEFINED: u8 = 0xf7;
const SIMPLE_F16: u8 = 0xf9;
const SIMPLE_F32: u8 = 0xfa;
const SIMPLE_F64: u8 = 0xfb;

const TAG_DATETIME: u64 = 0;
const TAG_EPOCH: u64 = 1;
const TAG_SET: u64 = 258;

/// Maximum nesting depth permitted when decoding CBOR values.
pub const MAX_DECODE_DEPTH: usize = 1024;
const MAX_PREALLOC: usize = 1024;

/// Encodes a [`Value`] into Tremula's restricted RFC 8949 CBOR profile.
pub fn encode_value(value: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    encode_value_into(value, &mut out);
    out
}

/// Appends the restricted CBOR encoding of `value` to `out`.
pub fn encode_value_into(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(SIMPLE_NULL),
        Value::Bool(false) => out.push(SIMPLE_FALSE),
        Value::Bool(true) => out.push(SIMPLE_TRUE),
        Value::Int(v) => {
            if *v >= 0 {
                write_head(out, MAJOR_UINT, *v as u64);
            } else {
                let encoded = (-1i128 - i128::from(*v)) as u64;
                write_head(out, MAJOR_NEGINT, encoded);
            }
        }
        Value::Float(v) => {
            out.push(SIMPLE_F64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Bytes(bytes) => {
            write_head(out, MAJOR_BYTES, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }
        Value::String(text) => {
            write_text(out, text);
        }
        Value::Array(items) => {
            write_head(out, MAJOR_ARRAY, items.len() as u64);
            for item in items {
                encode_value_into(item, out);
            }
        }
        Value::Map(map) => {
            write_head(out, MAJOR_MAP, map.len() as u64);
            for (k, v) in map {
                write_text(out, k);
                encode_value_into(v, out);
            }
        }
        Value::Set(items) => {
            write_head(out, MAJOR_TAG, TAG_SET);
            write_head(out, MAJOR_ARRAY, items.len() as u64);
            for item in items {
                encode_value_into(item, out);
            }
        }
        Value::Time(rfc3339) => {
            write_head(out, MAJOR_TAG, TAG_DATETIME);
            write_text(out, rfc3339);
        }
    }
}

pub(crate) fn write_head(out: &mut Vec<u8>, major: u8, value: u64) {
    let prefix = major << 5;
    if value < 24 {
        out.push(prefix | (value as u8));
    } else if value <= u64::from(u8::MAX) {
        out.push(prefix | 24);
        out.push(value as u8);
    } else if value <= u64::from(u16::MAX) {
        out.push(prefix | 25);
        out.extend_from_slice(&(value as u16).to_be_bytes());
    } else if value <= u64::from(u32::MAX) {
        out.push(prefix | 26);
        out.extend_from_slice(&(value as u32).to_be_bytes());
    } else {
        out.push(prefix | 27);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

pub(crate) fn write_text(out: &mut Vec<u8>, text: &str) {
    write_head(out, MAJOR_TEXT, text.len() as u64);
    out.extend_from_slice(text.as_bytes());
}

/// Decodes a [`Value`] from Tremula's restricted RFC 8949 CBOR profile.
///
/// Rejects indefinite lengths, unsupported tags, non-text map keys, duplicate map keys,
/// invalid UTF-8, excessive nesting depth, and trailing bytes.
pub fn decode_value(bytes: &[u8]) -> Result<Value> {
    decode_value_with_depth(bytes, MAX_DECODE_DEPTH)
}

/// Decodes a [`Value`] with an explicit maximum nesting depth.
pub fn decode_value_with_depth(bytes: &[u8], max_depth: usize) -> Result<Value> {
    let mut reader = CborReader::new(bytes);
    let value = reader.read_value(max_depth)?;
    if reader.remaining() != 0 {
        return Err(TremulaError::Protocol(format!(
            "trailing {} byte(s) after CBOR payload",
            reader.remaining()
        )));
    }
    Ok(value)
}

/// Encodes an error payload `{"code": ..., "message": ...}`.
pub fn encode_error(code: &str, message: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(code.len() + message.len() + 24);
    write_head(&mut out, MAJOR_MAP, 2);
    write_text(&mut out, "code");
    write_text(&mut out, code);
    write_text(&mut out, "message");
    write_text(&mut out, message);
    out
}

/// Decodes an error frame payload into a [`TremulaError`].
pub fn decode_error(bytes: &[u8]) -> Result<TremulaError> {
    let val = decode_value(bytes)?;
    match val {
        Value::Map(mut map) => {
            let code = map
                .remove("code")
                .and_then(|v| v.into_string().ok())
                .unwrap_or_else(|| "ERR".to_owned());
            let message = map
                .remove("message")
                .and_then(|v| v.into_string().ok())
                .unwrap_or_else(|| "Unknown error".to_owned());
            Ok(TremulaError::from_server(code, message))
        }
        other => Ok(TremulaError::from_server("ERR", other.to_string())),
    }
}

struct CborReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> CborReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    fn read_byte(&mut self) -> Result<u8> {
        if self.pos >= self.data.len() {
            return Err(TremulaError::Protocol(
                "unexpected end of CBOR input".into(),
            ));
        }
        let b = self.data[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        if len > self.remaining() {
            return Err(TremulaError::Protocol(format!(
                "truncated CBOR payload: need {len} bytes, {} remaining",
                self.remaining()
            )));
        }
        let slice = &self.data[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn read_arg(&mut self, ai: u8) -> Result<u64> {
        match ai {
            0..=23 => Ok(u64::from(ai)),
            24 => Ok(u64::from(self.read_byte()?)),
            25 => {
                let b = self.read_exact(2)?;
                Ok(u64::from(u16::from_be_bytes([b[0], b[1]])))
            }
            26 => {
                let b = self.read_exact(4)?;
                Ok(u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])))
            }
            27 => {
                let b = self.read_exact(8)?;
                Ok(u64::from_be_bytes([
                    b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                ]))
            }
            31 => Err(TremulaError::Protocol(
                "indefinite-length CBOR items are not permitted".into(),
            )),
            other => Err(TremulaError::Protocol(format!(
                "reserved CBOR additional info: {other}"
            ))),
        }
    }

    fn read_len(&mut self, ai: u8, min_bytes_per_item: usize) -> Result<usize> {
        let raw = self.read_arg(ai)?;
        let len = usize::try_from(raw)
            .map_err(|_| TremulaError::Protocol("CBOR length exceeds addressable memory".into()))?;
        let min_total = len
            .checked_mul(min_bytes_per_item)
            .ok_or_else(|| TremulaError::Protocol("CBOR length overflow".into()))?;
        if min_total > self.remaining() {
            return Err(TremulaError::Protocol(
                "truncated CBOR container or byte string".into(),
            ));
        }
        Ok(len)
    }

    fn read_text(&mut self) -> Result<String> {
        let initial = self.read_byte()?;
        if (initial >> 5) != MAJOR_TEXT {
            return Err(TremulaError::Protocol("expected CBOR text string".into()));
        }
        self.read_text_body(initial & 0x1f)
    }

    fn read_text_body(&mut self, ai: u8) -> Result<String> {
        let len = self.read_len(ai, 1)?;
        let slice = self.read_exact(len)?;
        let s = std::str::from_utf8(slice)
            .map_err(|_| TremulaError::Protocol("invalid UTF-8 in CBOR text string".into()))?;
        Ok(s.to_owned())
    }

    fn read_value(&mut self, depth: usize) -> Result<Value> {
        let initial = self.read_byte()?;
        let major = initial >> 5;
        let ai = initial & 0x1f;

        match major {
            MAJOR_UINT => {
                let u = self.read_arg(ai)?;
                let i = i64::try_from(u).map_err(|_| {
                    TremulaError::Protocol("CBOR unsigned integer exceeds i64::MAX".into())
                })?;
                Ok(Value::Int(i))
            }
            MAJOR_NEGINT => {
                let u = self.read_arg(ai)?;
                if u > i64::MAX as u64 {
                    return Err(TremulaError::Protocol(
                        "CBOR negative integer below i64::MIN".into(),
                    ));
                }
                let i = (-1i128 - i128::from(u)) as i64;
                Ok(Value::Int(i))
            }
            MAJOR_BYTES => {
                let len = self.read_len(ai, 1)?;
                let slice = self.read_exact(len)?;
                Ok(Value::Bytes(slice.to_vec()))
            }
            MAJOR_TEXT => Ok(Value::String(self.read_text_body(ai)?)),
            MAJOR_ARRAY => {
                if depth == 0 {
                    return Err(TremulaError::Protocol(
                        "CBOR payload is nested too deeply".into(),
                    ));
                }
                let len = self.read_len(ai, 1)?;
                let mut arr = Vec::with_capacity(len.min(MAX_PREALLOC));
                for _ in 0..len {
                    arr.push(self.read_value(depth - 1)?);
                }
                Ok(Value::Array(arr))
            }
            MAJOR_MAP => {
                if depth == 0 {
                    return Err(TremulaError::Protocol(
                        "CBOR payload is nested too deeply".into(),
                    ));
                }
                let len = self.read_len(ai, 2)?;
                let mut map = Map::new();
                for _ in 0..len {
                    let key = self.read_text()?;
                    let val = self.read_value(depth - 1)?;
                    if map.insert(key, val).is_some() {
                        return Err(TremulaError::Protocol("CBOR map has duplicate keys".into()));
                    }
                }
                Ok(Value::Map(map))
            }
            MAJOR_TAG => {
                let tag = self.read_arg(ai)?;
                self.read_tagged(tag, depth)
            }
            MAJOR_SIMPLE => self.read_simple(initial),
            _ => unreachable!(),
        }
    }

    fn read_tagged(&mut self, tag: u64, depth: usize) -> Result<Value> {
        if depth == 0 {
            return Err(TremulaError::Protocol(
                "CBOR payload is nested too deeply".into(),
            ));
        }
        match tag {
            TAG_DATETIME => {
                let text = self.read_text()?;
                if !is_plausible_rfc3339(&text) {
                    return Err(TremulaError::Protocol(format!(
                        "invalid RFC 3339 datetime: {text:?}"
                    )));
                }
                Ok(Value::Time(text))
            }
            TAG_EPOCH => match self.read_value(depth - 1)? {
                Value::Int(secs) => Ok(Value::time_from_unix_secs(secs)),
                Value::Float(secs) => Value::time_from_unix_f64(secs),
                _ => Err(TremulaError::Protocol(
                    "CBOR tag 1 (epoch time) requires an integer or float".into(),
                )),
            },
            TAG_SET => match self.read_value(depth - 1)? {
                Value::Array(items) => Ok(Value::Set(items)),
                _ => Err(TremulaError::Protocol(
                    "CBOR tag 258 (set) requires an array".into(),
                )),
            },
            other => Err(TremulaError::Protocol(format!(
                "unsupported CBOR tag: {other}"
            ))),
        }
    }

    fn read_simple(&mut self, initial: u8) -> Result<Value> {
        match initial {
            SIMPLE_FALSE => Ok(Value::Bool(false)),
            SIMPLE_TRUE => Ok(Value::Bool(true)),
            SIMPLE_NULL | SIMPLE_UNDEFINED => Ok(Value::Null),
            SIMPLE_F16 => {
                let b = self.read_exact(2)?;
                let bits = u16::from_be_bytes([b[0], b[1]]);
                Ok(Value::Float(decode_f16(bits)))
            }
            SIMPLE_F32 => {
                let b = self.read_exact(4)?;
                Ok(Value::Float(f64::from(f32::from_be_bytes([
                    b[0], b[1], b[2], b[3],
                ]))))
            }
            SIMPLE_F64 => {
                let b = self.read_exact(8)?;
                Ok(Value::Float(f64::from_be_bytes([
                    b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                ])))
            }
            other => Err(TremulaError::Protocol(format!(
                "unsupported CBOR simple value: 0x{other:02x}"
            ))),
        }
    }
}

/// Decodes an IEEE 754 binary16 (half-precision float) to `f64` per RFC 8949 Appendix D.
fn decode_f16(half: u16) -> f64 {
    let sign = if (half & 0x8000) != 0 { -1.0 } else { 1.0 };
    let exp = ((half >> 10) & 0x1f) as i32;
    let mant = (half & 0x03ff) as u32;

    let val = if exp == 0 {
        f64::from(mant) * 2.0_f64.powi(-24)
    } else if exp != 31 {
        f64::from(mant + 1024) * 2.0_f64.powi(exp - 25)
    } else if mant == 0 {
        f64::INFINITY
    } else {
        f64::NAN
    };
    sign * val
}

/// Validates basic RFC 3339 timestamp structure (YYYY-MM-DD[T|t| ]HH:MM:SS[.frac](Z|z|+HH:MM|-HH:MM)).
fn is_plausible_rfc3339(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20 {
        return false;
    }
    let digits = |idxs: &[usize]| idxs.iter().all(|&i| b[i].is_ascii_digit());
    if !digits(&[0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18]) {
        return false;
    }
    if b[4] != b'-' || b[7] != b'-' || b[13] != b':' || b[16] != b':' {
        return false;
    }
    if !matches!(b[10], b'T' | b't' | b' ') {
        return false;
    }
    let mut pos = 19;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        while pos < b.len() && b[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == frac_start {
            return false;
        }
    }
    if pos >= b.len() {
        return false;
    }
    match b[pos] {
        b'Z' | b'z' => pos + 1 == b.len(),
        b'+' | b'-' => {
            pos + 6 == b.len()
                && b[pos + 1].is_ascii_digit()
                && b[pos + 2].is_ascii_digit()
                && b[pos + 3] == b':'
                && b[pos + 4].is_ascii_digit()
                && b[pos + 5].is_ascii_digit()
        }
        _ => false,
    }
}
