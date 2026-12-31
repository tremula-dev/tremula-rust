use tokio::io::{AsyncRead, AsyncReadExt};

use crate::cbor::{decode_value, encode_value_into, write_head, write_text};
use crate::error::{Result, TremulaError};
use crate::value::{Map, Value};

/// Wire protocol version.
pub const PROTOCOL_VERSION: u8 = 1;
/// Size of the big-endian wire frame header in bytes.
pub const HEADER_LEN: usize = 8;
/// Maximum permitted frame payload length (64 MiB).
pub const MAX_FRAME_LEN: usize = 67_108_864;
/// Reserved frame ID for NO_REPLY requests and connection-level errors.
pub const CONNECTION_ID: u16 = 0;

/// Frame type encoded in the low 4 bits of header byte 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Request = 1,
    Response = 2,
    Error = 3,
    Push = 4,
}

impl FrameType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Request),
            2 => Ok(Self::Response),
            3 => Ok(Self::Error),
            4 => Ok(Self::Push),
            other => Err(TremulaError::Protocol(format!(
                "unknown wire frame type: {other}"
            ))),
        }
    }
}

/// Bitflags carried in header byte 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameFlags(pub u8);

impl FrameFlags {
    pub const NONE: Self = Self(0x00);
    /// Request only: do not send a Response or Error; frame ID MUST be 0.
    pub const NO_REPLY: Self = Self(0x01);
    /// Request only: forwarded by a cluster node; receiver must not route onward.
    pub const FORWARDED: Self = Self(0x04);
    /// Push only: final frame of a subscription.
    pub const END_OF_STREAM: Self = Self(0x08);

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub fn validate(self, frame_type: FrameType, id: u16) -> Result<()> {
        let allowed = match frame_type {
            FrameType::Request => Self::NO_REPLY.0 | Self::FORWARDED.0,
            FrameType::Response | FrameType::Error => 0,
            FrameType::Push => Self::END_OF_STREAM.0,
        };
        if (self.0 & !allowed) != 0 {
            return Err(TremulaError::Protocol(format!(
                "invalid flags 0x{:02x} for frame type {:?}",
                self.0, frame_type
            )));
        }
        match frame_type {
            FrameType::Request => {
                if self.contains(Self::NO_REPLY) && id != CONNECTION_ID {
                    return Err(TremulaError::Protocol(
                        "NO_REPLY request must use frame id 0".into(),
                    ));
                }
                if !self.contains(Self::NO_REPLY) && id == CONNECTION_ID {
                    return Err(TremulaError::Protocol(
                        "request without NO_REPLY must use a non-zero frame id".into(),
                    ));
                }
            }
            FrameType::Response | FrameType::Push => {
                if id == CONNECTION_ID {
                    return Err(TremulaError::Protocol(format!(
                        "{frame_type:?} frame must use a non-zero frame id"
                    )));
                }
            }
            FrameType::Error => {}
        }
        Ok(())
    }
}

/// A framed Tremula wire message (8-byte header + CBOR payload).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub frame_type: FrameType,
    pub flags: FrameFlags,
    pub id: u16,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(frame_type: FrameType, flags: FrameFlags, id: u16, payload: Vec<u8>) -> Self {
        Self {
            frame_type,
            flags,
            id,
            payload,
        }
    }

    /// Validates and encodes this frame into a new byte vector.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(HEADER_LEN + self.payload.len());
        self.encode_into(&mut buf)?;
        Ok(buf)
    }

    /// Validates and appends this frame onto `buf`.
    pub fn encode_into(&self, buf: &mut Vec<u8>) -> Result<()> {
        self.flags.validate(self.frame_type, self.id)?;
        if self.payload.len() > MAX_FRAME_LEN {
            return Err(TremulaError::Protocol(format!(
                "frame payload {} exceeds maximum {} bytes",
                self.payload.len(),
                MAX_FRAME_LEN
            )));
        }
        let byte0 = (PROTOCOL_VERSION << 4) | (self.frame_type as u8);
        buf.push(byte0);
        buf.push(self.flags.bits());
        buf.extend_from_slice(&self.id.to_be_bytes());
        buf.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        buf.extend_from_slice(&self.payload);
        Ok(())
    }

    /// Decodes a single complete frame from `bytes`, rejecting trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN {
            return Err(TremulaError::Protocol(
                "frame shorter than 8-byte header".into(),
            ));
        }
        let (frame_type, flags, id, len) = parse_header(&bytes[..HEADER_LEN])?;
        if bytes.len() != HEADER_LEN + len {
            return Err(TremulaError::Protocol(format!(
                "frame length mismatch: header declares {len} payload bytes, got {}",
                bytes.len() - HEADER_LEN
            )));
        }
        Ok(Self {
            frame_type,
            flags,
            id,
            payload: bytes[HEADER_LEN..].to_vec(),
        })
    }

    /// Reads one frame from an async byte stream.
    pub async fn read_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Self> {
        let mut header = [0u8; HEADER_LEN];
        reader.read_exact(&mut header).await?;
        let (frame_type, flags, id, len) = parse_header(&header)?;
        let mut payload = vec![0u8; len];
        if len > 0 {
            reader.read_exact(&mut payload).await?;
        }
        Ok(Self {
            frame_type,
            flags,
            id,
            payload,
        })
    }
}

fn parse_header(header: &[u8]) -> Result<(FrameType, FrameFlags, u16, usize)> {
    let version = header[0] >> 4;
    if version != PROTOCOL_VERSION {
        return Err(TremulaError::Protocol(format!(
            "unsupported wire protocol version: {version}"
        )));
    }
    let frame_type = FrameType::from_u8(header[0] & 0x0f)?;
    let flags = FrameFlags(header[1]);
    let id = u16::from_be_bytes([header[2], header[3]]);
    flags.validate(frame_type, id)?;
    let len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if len > MAX_FRAME_LEN {
        return Err(TremulaError::Protocol(format!(
            "frame payload length {len} exceeds maximum {MAX_FRAME_LEN}"
        )));
    }
    Ok((frame_type, flags, id, len))
}

/// Path argument in a [`Request`]: either a UTF-8 text path or raw binary path plan/handle bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestPath {
    Text(String),
    Binary(Vec<u8>),
}

impl From<String> for RequestPath {
    fn from(s: String) -> Self {
        Self::Text(s)
    }
}

impl From<&str> for RequestPath {
    fn from(s: &str) -> Self {
        Self::Text(s.to_owned())
    }
}

impl From<Vec<u8>> for RequestPath {
    fn from(b: Vec<u8>) -> Self {
        Self::Binary(b)
    }
}

impl From<&[u8]> for RequestPath {
    fn from(b: &[u8]) -> Self {
        Self::Binary(b.to_vec())
    }
}

/// A Tremula command request: `[op, path?, value?, opts?]` with trailing nulls omitted.
#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub op: String,
    pub path: Option<RequestPath>,
    pub value: Option<Value>,
    pub opts: Option<Map>,
}

impl Request {
    /// Creates a new request with only an operation name.
    pub fn new(op: impl Into<String>) -> Self {
        Self {
            op: op.into(),
            path: None,
            value: None,
            opts: None,
        }
    }

    pub fn with_path(mut self, path: impl Into<RequestPath>) -> Self {
        self.path = Some(path.into());
        self
    }

    pub fn with_plan(mut self, plan: impl Into<Vec<u8>>) -> Self {
        self.path = Some(RequestPath::Binary(plan.into()));
        self
    }

    pub fn with_value(mut self, value: impl Into<Value>) -> Self {
        let v = value.into();
        self.value = if v.is_null() { None } else { Some(v) };
        self
    }

    pub fn with_opts(mut self, opts: Map) -> Self {
        self.opts = if opts.is_empty() { None } else { Some(opts) };
        self
    }

    pub fn with_opt(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        let v = value.into();
        if !v.is_null() {
            self.opts.get_or_insert_with(Map::new).insert(key.into(), v);
        }
        self
    }

    /// Returns the text path if this request carries a text path.
    pub fn text_path(&self) -> Option<&str> {
        match &self.path {
            Some(RequestPath::Text(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Number of array elements after omitting trailing nulls.
    pub fn arity(&self) -> usize {
        if self.opts.as_ref().is_some_and(|m| !m.is_empty()) {
            4
        } else if self.value.as_ref().is_some_and(|v| !v.is_null()) {
            3
        } else if self.path.is_some() {
            2
        } else {
            1
        }
    }

    /// Converts this request into a [`Value::Array`] (used when nesting inside `batch`).
    pub fn to_value(&self) -> Value {
        let arity = self.arity();
        let mut elems = Vec::with_capacity(arity);
        elems.push(Value::String(self.op.clone()));
        if arity > 1 {
            match &self.path {
                Some(RequestPath::Text(s)) => elems.push(Value::String(s.clone())),
                Some(RequestPath::Binary(b)) => elems.push(Value::Bytes(b.clone())),
                None => elems.push(Value::Null),
            }
        }
        if arity > 2 {
            elems.push(self.value.clone().unwrap_or(Value::Null));
        }
        if arity > 3 {
            elems.push(self.opts.clone().map(Value::Map).unwrap_or(Value::Null));
        }
        Value::Array(elems)
    }

    /// Encodes this request as a CBOR array payload `[op, path?, value?, opts?]`.
    pub fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        self.encode_cbor_into(&mut out);
        out
    }

    /// Appends this request's CBOR payload directly into `out`.
    pub fn encode_cbor_into(&self, out: &mut Vec<u8>) {
        let arity = self.arity();
        write_head(out, 4, arity as u64);
        write_text(out, &self.op);
        if arity > 1 {
            match &self.path {
                Some(RequestPath::Text(s)) => write_text(out, s),
                Some(RequestPath::Binary(b)) => {
                    write_head(out, 2, b.len() as u64);
                    out.extend_from_slice(b);
                }
                None => out.push(0xf6),
            }
        }
        if arity > 2 {
            match &self.value {
                Some(v) => encode_value_into(v, out),
                None => out.push(0xf6),
            }
        }
        if arity > 3 {
            match &self.opts {
                Some(opts) => {
                    write_head(out, 5, opts.len() as u64);
                    for (k, v) in opts {
                        write_text(out, k);
                        encode_value_into(v, out);
                    }
                }
                None => out.push(0xf6),
            }
        }
    }

    /// Decodes a request from a CBOR payload.
    pub fn decode_cbor(bytes: &[u8]) -> Result<Self> {
        let val = decode_value(bytes)?;
        Self::from_value(val)
    }

    /// Decodes a request from a [`Value::Array`].
    pub fn from_value(value: Value) -> Result<Self> {
        let elems = match value {
            Value::Array(a) => a,
            _ => {
                return Err(TremulaError::Protocol(
                    "request payload must be a CBOR array [op, path?, value?, opts?]".into(),
                ))
            }
        };
        if elems.is_empty() || elems.len() > 4 {
            return Err(TremulaError::Protocol(format!(
                "request must have 1 to 4 elements, got {}",
                elems.len()
            )));
        }
        let mut iter = elems.into_iter();
        let op = match iter.next().unwrap() {
            Value::String(s) => s,
            _ => return Err(TremulaError::Protocol("request op must be text".into())),
        };
        let path = match iter.next() {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(RequestPath::Text(s)),
            Some(Value::Bytes(b)) => Some(RequestPath::Binary(b)),
            Some(_) => {
                return Err(TremulaError::Protocol(
                    "request path must be text, bytes, or null".into(),
                ))
            }
        };
        let value = match iter.next() {
            None | Some(Value::Null) => None,
            Some(v) => Some(v),
        };
        let opts = match iter.next() {
            None | Some(Value::Null) => None,
            Some(Value::Map(m)) => Some(m),
            Some(_) => {
                return Err(TremulaError::Protocol(
                    "request opts must be a map or null".into(),
                ))
            }
        };
        Ok(Self {
            op,
            path,
            value,
            opts,
        })
    }
}
