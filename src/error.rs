use std::fmt;

/// Result alias for Tremula client operations.
pub type Result<T> = std::result::Result<T, TremulaError>;

/// Errors returned by Tremula clients, framing/CBOR codecs, and server responses.
#[derive(Debug)]
pub enum TremulaError {
    /// Generic server command error (`code` and human-readable `message`).
    Server { code: String, message: String },
    /// Server rejected operation due to wrong value type (`WRONGTYPE`).
    WrongType(String),
    /// Server rejected path syntax or usage (`INVALIDPATH`).
    InvalidPath(String),
    /// Server reached its memory limit (`OOM`).
    OutOfMemory(String),
    /// Wire framing, restricted CBOR codec, or protocol violation error.
    Protocol(String),
    /// Underlying transport I/O error.
    Io(std::io::Error),
    /// Connection or client was closed before a reply arrived.
    Closed(String),
    /// Request or operation timed out.
    Timeout,
    /// Serde serialization or deserialization error when converting to/from [`crate::Value`].
    #[cfg(feature = "serde")]
    Serde(String),
}

impl TremulaError {
    /// Constructs the appropriate error variant from a server Error frame payload.
    pub fn from_server(code: impl Into<String>, message: impl Into<String>) -> Self {
        let code = code.into();
        let message = message.into();
        match code.as_str() {
            "WRONGTYPE" => Self::WrongType(message),
            "INVALIDPATH" => Self::InvalidPath(message),
            "OOM" => Self::OutOfMemory(message),
            _ => Self::Server { code, message },
        }
    }

    /// Returns the server error code if this error originated from a server Error frame.
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Server { code, .. } => Some(code.as_str()),
            Self::WrongType(_) => Some("WRONGTYPE"),
            Self::InvalidPath(_) => Some("INVALIDPATH"),
            Self::OutOfMemory(_) => Some("OOM"),
            _ => None,
        }
    }

    /// Returns true if the server returned `TRYAGAIN`.
    pub fn is_try_again(&self) -> bool {
        matches!(self, Self::Server { code, .. } if code == "TRYAGAIN")
    }

    /// Returns true if the error is transient and eligible for cluster failover retry.
    pub fn is_transient(&self) -> bool {
        self.is_lost() || self.is_try_again()
    }

    /// Whether there was no reply.
    pub(crate) fn is_lost(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Closed(_) | Self::Timeout)
    }
}

impl fmt::Display for TremulaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server { code, message } => write!(f, "{code}: {message}"),
            Self::WrongType(msg) => write!(f, "WRONGTYPE: {msg}"),
            Self::InvalidPath(msg) => write!(f, "INVALIDPATH: {msg}"),
            Self::OutOfMemory(msg) => write!(f, "OOM: {msg}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::Io(err) => write!(f, "io error: {err}"),
            Self::Closed(msg) => write!(f, "connection closed: {msg}"),
            Self::Timeout => write!(f, "request timed out"),
            #[cfg(feature = "serde")]
            Self::Serde(msg) => write!(f, "serde error: {msg}"),
        }
    }
}

impl std::error::Error for TremulaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for TremulaError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}
