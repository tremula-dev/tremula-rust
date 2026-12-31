use std::collections::HashMap;
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, MutexGuard};
use tokio::task::JoinHandle;

use crate::cbor::{decode_error, decode_value};
use crate::error::{Result, TremulaError};
use crate::frame::{Frame, FrameFlags, FrameType, Request, RequestPath, CONNECTION_ID};
use crate::subscription::Subscription;
use crate::value::{Map, Value};

/// Default Tremula server port.
pub const DEFAULT_PORT: u16 = 7420;
/// Maximum number of requests encoded in a single pipelined batch.
pub const MAX_PIPELINE_BATCH: usize = 16_384;
/// Default channel buffer size for live push subscriptions.
pub const DEFAULT_SUBSCRIPTION_BUFFER: usize = 64;

/// TLS configuration for encrypted client connections.
#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    /// Optional PEM-encoded CA certificate(s) added to the root trust store.
    pub ca_cert_pem: Option<Vec<u8>>,
    /// Optional TLS SNI / certificate verification hostname override (`tls_name`).
    pub server_name: Option<String>,
}

impl TlsConfig {
    /// Creates a TLS configuration using Mozilla's WebPKI root certificates.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds custom PEM-encoded CA certificate bytes to the trust store.
    pub fn with_ca_cert_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.ca_cert_pem = Some(pem.into());
        self
    }

    /// Loads custom PEM-encoded CA certificate(s) from a file path.
    pub fn with_ca_cert_file(mut self, path: impl AsRef<Path>) -> Result<Self> {
        let pem = std::fs::read(path)?;
        self.ca_cert_pem = Some(pem);
        Ok(self)
    }

    /// Overrides the TLS SNI / server certificate hostname.
    pub fn with_server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = Some(name.into());
        self
    }
}

/// Configuration for connecting a standalone [`Client`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub host: String,
    pub port: u16,
    pub token: Option<String>,
    pub tls: Option<TlsConfig>,
    pub connect_timeout: Option<Duration>,
    pub request_timeout: Option<Duration>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port: DEFAULT_PORT,
            token: None,
            tls: None,
            connect_timeout: None,
            request_timeout: None,
        }
    }
}

impl ClientConfig {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            ..Self::default()
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }
}

/// Options for [`Client::set_with_options`] and [`crate::ClusterClient::set_with_options`].
#[derive(Debug, Clone, Default)]
pub struct SetOptions {
    pub ttl_ms: Option<i64>,
    pub ttl_s: Option<i64>,
    pub idle_ttl_ms: Option<i64>,
    pub expires_at: Option<String>,
    pub nx: bool,
    pub xx: bool,
    pub keep_ttl: bool,
    pub if_version: Option<i64>,
    pub consistency: Option<String>,
}

impl SetOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ttl_ms(mut self, ms: i64) -> Self {
        self.ttl_ms = Some(ms);
        self
    }

    pub fn ttl_s(mut self, secs: i64) -> Self {
        self.ttl_s = Some(secs);
        self
    }

    pub fn idle_ttl_ms(mut self, ms: i64) -> Self {
        self.idle_ttl_ms = Some(ms);
        self
    }

    pub fn expires_at(mut self, rfc3339: impl Into<String>) -> Self {
        self.expires_at = Some(rfc3339.into());
        self
    }

    pub fn nx(mut self) -> Self {
        self.nx = true;
        self
    }

    pub fn xx(mut self) -> Self {
        self.xx = true;
        self
    }

    pub fn keep_ttl(mut self) -> Self {
        self.keep_ttl = true;
        self
    }

    pub fn if_version(mut self, version: i64) -> Self {
        self.if_version = Some(version);
        self
    }

    pub fn consistency(mut self, level: impl Into<String>) -> Self {
        self.consistency = Some(level.into());
        self
    }

    pub(crate) fn into_map(self) -> Option<Map> {
        let mut opts = Map::new();
        if let Some(c) = self.consistency {
            opts.insert("consistency".into(), Value::String(c));
        }
        if let Some(ms) = self.ttl_ms {
            opts.insert("ttl_ms".into(), Value::Int(ms));
        }
        if let Some(s) = self.ttl_s {
            opts.insert("ttl_ms".into(), Value::Int(s.saturating_mul(1000)));
        }
        if let Some(ms) = self.idle_ttl_ms {
            opts.insert("idle_ttl_ms".into(), Value::Int(ms));
        }
        if let Some(ts) = self.expires_at {
            opts.insert("expires_at".into(), Value::Time(ts));
        }
        if self.nx {
            opts.insert("nx".into(), Value::Bool(true));
        }
        if self.xx {
            opts.insert("xx".into(), Value::Bool(true));
        }
        if self.keep_ttl {
            opts.insert("keep_ttl".into(), Value::Bool(true));
        }
        if let Some(ver) = self.if_version {
            opts.insert("if_version".into(), Value::Int(ver));
        }
        if opts.is_empty() {
            None
        } else {
            Some(opts)
        }
    }
}

/// Options for [`Client::merge_with_options`].
#[derive(Debug, Clone, Default)]
pub struct MergeOptions {
    pub ttl_ms: Option<i64>,
    pub ttl_s: Option<i64>,
    pub expires_at: Option<String>,
    pub consistency: Option<String>,
}

impl MergeOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ttl_ms(mut self, ms: i64) -> Self {
        self.ttl_ms = Some(ms);
        self
    }

    pub fn ttl_s(mut self, secs: i64) -> Self {
        self.ttl_s = Some(secs);
        self
    }

    pub fn expires_at(mut self, rfc3339: impl Into<String>) -> Self {
        self.expires_at = Some(rfc3339.into());
        self
    }

    pub fn consistency(mut self, level: impl Into<String>) -> Self {
        self.consistency = Some(level.into());
        self
    }

    pub(crate) fn into_map(self) -> Option<Map> {
        let mut opts = Map::new();
        if let Some(c) = self.consistency {
            opts.insert("consistency".into(), Value::String(c));
        }
        if let Some(ms) = self.ttl_ms {
            opts.insert("ttl_ms".into(), Value::Int(ms));
        }
        if let Some(s) = self.ttl_s {
            opts.insert("ttl_ms".into(), Value::Int(s.saturating_mul(1000)));
        }
        if let Some(ts) = self.expires_at {
            opts.insert("expires_at".into(), Value::Time(ts));
        }
        if opts.is_empty() {
            None
        } else {
            Some(opts)
        }
    }
}

/// Options for [`Client::expire`].
#[derive(Debug, Clone, Default)]
pub struct ExpireOptions {
    pub ttl_ms: Option<i64>,
    pub ttl_s: Option<i64>,
    pub idle_ttl_ms: Option<i64>,
    pub expires_at: Option<String>,
    pub consistency: Option<String>,
}

impl ExpireOptions {
    pub fn ttl_ms(ms: i64) -> Self {
        Self {
            ttl_ms: Some(ms),
            ..Self::default()
        }
    }

    pub fn ttl_s(secs: i64) -> Self {
        Self {
            ttl_s: Some(secs),
            ..Self::default()
        }
    }

    pub fn idle_ttl_ms(ms: i64) -> Self {
        Self {
            idle_ttl_ms: Some(ms),
            ..Self::default()
        }
    }

    pub fn expires_at(rfc3339: impl Into<String>) -> Self {
        Self {
            expires_at: Some(rfc3339.into()),
            ..Self::default()
        }
    }

    pub fn consistency(mut self, level: impl Into<String>) -> Self {
        self.consistency = Some(level.into());
        self
    }

    pub(crate) fn into_map(self) -> Option<Map> {
        let mut opts = Map::new();
        if let Some(c) = self.consistency {
            opts.insert("consistency".into(), Value::String(c));
        }
        if let Some(ms) = self.ttl_ms {
            opts.insert("ttl_ms".into(), Value::Int(ms));
        }
        if let Some(s) = self.ttl_s {
            opts.insert("ttl_ms".into(), Value::Int(s.saturating_mul(1000)));
        }
        if let Some(ms) = self.idle_ttl_ms {
            opts.insert("idle_ttl_ms".into(), Value::Int(ms));
        }
        if let Some(ts) = self.expires_at {
            opts.insert("expires_at".into(), Value::Time(ts));
        }
        if opts.is_empty() {
            None
        } else {
            Some(opts)
        }
    }
}

/// Options for [`Client::stream_add`].
#[derive(Debug, Clone, Default)]
pub struct StreamAddOptions {
    pub id: Option<String>,
    pub max_len: Option<i64>,
    pub max_age_ms: Option<i64>,
    pub consistency: Option<String>,
}

impl StreamAddOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    pub fn max_len(mut self, max_len: i64) -> Self {
        self.max_len = Some(max_len);
        self
    }

    pub fn max_age_ms(mut self, max_age_ms: i64) -> Self {
        self.max_age_ms = Some(max_age_ms);
        self
    }

    pub fn consistency(mut self, level: impl Into<String>) -> Self {
        self.consistency = Some(level.into());
        self
    }

    pub(crate) fn into_map(self) -> Option<Map> {
        let mut opts = Map::new();
        if let Some(c) = self.consistency {
            opts.insert("consistency".into(), Value::String(c));
        }
        if let Some(id) = self.id {
            opts.insert("id".into(), Value::String(id));
        }
        if let Some(v) = self.max_len {
            opts.insert("max_len".into(), Value::Int(v));
        }
        if let Some(v) = self.max_age_ms {
            opts.insert("max_age_ms".into(), Value::Int(v));
        }
        if opts.is_empty() {
            None
        } else {
            Some(opts)
        }
    }
}

/// Options for [`Client::ts_add`].
#[derive(Debug, Clone, Default)]
pub struct TsAddOptions {
    pub timestamp_ms: Option<i64>,
    pub max_len: Option<i64>,
    pub max_age_ms: Option<i64>,
    pub consistency: Option<String>,
}

impl TsAddOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn timestamp_ms(mut self, ts: i64) -> Self {
        self.timestamp_ms = Some(ts);
        self
    }

    pub fn max_len(mut self, max_len: i64) -> Self {
        self.max_len = Some(max_len);
        self
    }

    pub fn max_age_ms(mut self, max_age_ms: i64) -> Self {
        self.max_age_ms = Some(max_age_ms);
        self
    }

    pub fn consistency(mut self, level: impl Into<String>) -> Self {
        self.consistency = Some(level.into());
        self
    }

    pub(crate) fn into_map(self) -> Option<Map> {
        let mut opts = Map::new();
        if let Some(c) = self.consistency {
            opts.insert("consistency".into(), Value::String(c));
        }
        if let Some(ts) = self.timestamp_ms {
            opts.insert("timestamp_ms".into(), Value::Int(ts));
        }
        if let Some(v) = self.max_len {
            opts.insert("max_len".into(), Value::Int(v));
        }
        if let Some(v) = self.max_age_ms {
            opts.insert("max_age_ms".into(), Value::Int(v));
        }
        if opts.is_empty() {
            None
        } else {
            Some(opts)
        }
    }
}

/// A precondition guard evaluated atomically before a `batch` runs.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchGuard {
    pub path: String,
    pub op: String,
    pub value: Option<Value>,
}

impl BatchGuard {
    pub fn exists(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            op: "exists".into(),
            value: None,
        }
    }

    pub fn not_exists(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            op: "not_exists".into(),
            value: None,
        }
    }

    pub fn version(path: impl Into<String>, version: i64) -> Self {
        Self {
            path: path.into(),
            op: "version".into(),
            value: Some(Value::Int(version)),
        }
    }

    pub fn eq(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, "==", value)
    }

    pub fn ne(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, "!=", value)
    }

    pub fn lt(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, "<", value)
    }

    pub fn lte(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, "<=", value)
    }

    pub fn gt(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, ">", value)
    }

    pub fn gte(path: impl Into<String>, value: impl Into<Value>) -> Self {
        Self::cmp(path, ">=", value)
    }

    pub fn cmp(path: impl Into<String>, op: impl Into<String>, value: impl Into<Value>) -> Self {
        Self {
            path: path.into(),
            op: op.into(),
            value: Some(value.into()),
        }
    }

    pub(crate) fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("path".into(), Value::String(self.path.clone()));
        map.insert("op".into(), Value::String(self.op.clone()));
        if let Some(v) = &self.value {
            map.insert("value".into(), v.clone());
        }
        Value::Map(map)
    }
}

struct SubscriptionEntry {
    /// Nothing once the subscriber has missed events, or isn't there any more. The id stays taken until the
    /// server has confirmed that it sends nothing else for it.
    tx: Option<mpsc::Sender<Value>>,
    lagged: Arc<AtomicBool>,
}

struct ClientState {
    next_id: u16,
    pending: HashMap<u16, oneshot::Sender<Frame>>,
    subscriptions: HashMap<u16, SubscriptionEntry>,
    closed: bool,
    close_reason: Option<String>,
}

impl ClientState {
    fn new() -> Self {
        Self {
            next_id: 1,
            pending: HashMap::new(),
            subscriptions: HashMap::new(),
            closed: false,
            close_reason: None,
        }
    }

    fn alloc_id(&mut self) -> Result<u16> {
        if self.closed {
            return Err(TremulaError::Closed(
                self.close_reason
                    .clone()
                    .unwrap_or_else(|| "client is closed".into()),
            ));
        }
        let start = self.next_id;
        let mut candidate = start;
        loop {
            if candidate != CONNECTION_ID
                && !self.pending.contains_key(&candidate)
                && !self.subscriptions.contains_key(&candidate)
            {
                self.next_id = if candidate == u16::MAX {
                    1
                } else {
                    candidate + 1
                };
                return Ok(candidate);
            }
            candidate = if candidate == u16::MAX {
                1
            } else {
                candidate + 1
            };
            if candidate == start {
                return Err(TremulaError::Protocol(
                    "no free request ids available on this connection".into(),
                ));
            }
        }
    }
}

struct ClientInner {
    writer: AsyncMutex<Box<dyn AsyncWrite + Send + Unpin>>,
    state: StdMutex<ClientState>,
    request_timeout: Option<Duration>,
    reader_handle: StdMutex<Option<JoinHandle<()>>>,
}

impl ClientInner {
    fn shut_down(&self, reason: impl Into<String>) {
        let reason = reason.into();
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        state.closed = true;
        state.close_reason = Some(reason);
        state.pending.clear();
        state.subscriptions.clear();
        drop(state);
        // Without its halves, the stream is closed even if somebody still has a clone of this client.
        if let Some(reader) = self.reader_handle.lock().unwrap().take() {
            reader.abort();
        }
        // Whoever is writing at the moment does this instead.
        if let Ok(mut writer) = self.writer.try_lock() {
            *writer = Box::new(tokio::io::sink());
        }
    }

    fn closed_error(&self) -> TremulaError {
        let state = self.state.lock().unwrap();
        TremulaError::Closed(
            state
                .close_reason
                .clone()
                .unwrap_or_else(|| "connection closed".into()),
        )
    }
}

/// The right to write. If a caller gives up in the middle of a frame, this closes the connection before anybody else
/// gets it, because nothing valid can follow.
struct WriteTurn<'a> {
    inner: &'a ClientInner,
    writer: MutexGuard<'a, Box<dyn AsyncWrite + Send + Unpin>>,
    unfinished: bool,
}

impl WriteTurn<'_> {
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let mut written = 0;
        while written < bytes.len() {
            // If this is given up, it has written nothing.
            let count = self.writer.write(&bytes[written..]).await?;
            if count == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            written += count;
            self.unfinished = written < bytes.len();
        }
        self.writer.flush().await
    }
}

impl Drop for WriteTurn<'_> {
    fn drop(&mut self) {
        // The lock is released after this.
        if self.unfinished {
            self.inner.shut_down("a request was given up in the middle");
        }
        if self.inner.state.lock().unwrap().closed {
            *self.writer = Box::new(tokio::io::sink());
        }
    }
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        if let Some(handle) = self.reader_handle.lock().unwrap().take() {
            handle.abort();
        }
    }
}

/// Async multiplexed binary CBOR client for a Tremula server.
///
/// `Client` is cheaply cloneable (`Arc`-backed) and safe to share concurrently across tasks.
#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl Client {
    /// Connects to a Tremula server over plain TCP with `TCP_NODELAY`.
    pub async fn connect(host: &str, port: u16) -> Result<Self> {
        Self::connect_with_config(ClientConfig::new(host, port)).await
    }

    /// Connects to a Tremula server using the supplied [`ClientConfig`] (TCP, TLS, auth, timeouts).
    pub async fn connect_with_config(config: ClientConfig) -> Result<Self> {
        let addr = (config.host.as_str(), config.port);
        let tcp = match config.connect_timeout {
            Some(dur) => tokio::time::timeout(dur, TcpStream::connect(addr))
                .await
                .map_err(|_| TremulaError::Timeout)??,
            None => TcpStream::connect(addr).await?,
        };
        tcp.set_nodelay(true)?;

        let client = if let Some(tls_cfg) = config.tls {
            let connector = build_tls_connector(&tls_cfg)?;
            let server_name_str = tls_cfg.server_name.unwrap_or_else(|| config.host.clone());
            let server_name = rustls::pki_types::ServerName::try_from(server_name_str.clone())
                .map_err(|_| {
                    TremulaError::Protocol(format!("invalid TLS server name: {server_name_str:?}"))
                })?;
            let tls_stream = match config.connect_timeout {
                Some(dur) => tokio::time::timeout(dur, connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| TremulaError::Timeout)??,
                None => connector.connect(server_name, tcp).await?,
            };
            Self::from_stream(tls_stream, config.request_timeout)
        } else {
            Self::from_stream(tcp, config.request_timeout)
        };

        if let Some(token) = config.token {
            client.auth(&token).await?;
        }
        Ok(client)
    }

    /// Connects to a Tremula server listening on a Unix domain socket.
    #[cfg(unix)]
    pub async fn connect_unix(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect_unix_with_token(path, None).await
    }

    /// Connects to a Tremula server over a Unix domain socket and optionally authenticates.
    #[cfg(unix)]
    pub async fn connect_unix_with_token(
        path: impl AsRef<Path>,
        token: Option<&str>,
    ) -> Result<Self> {
        let stream = tokio::net::UnixStream::connect(path).await?;
        let client = Self::from_stream(stream, None);
        if let Some(tok) = token {
            client.auth(tok).await?;
        }
        Ok(client)
    }

    /// Wraps any async byte stream as a multiplexed Tremula [`Client`].
    pub fn from_stream<S>(stream: S, request_timeout: Option<Duration>) -> Self
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (read_half, write_half) = tokio::io::split(stream);
        let inner = Arc::new(ClientInner {
            writer: AsyncMutex::new(Box::new(write_half)),
            state: StdMutex::new(ClientState::new()),
            request_timeout,
            reader_handle: StdMutex::new(None),
        });
        let weak = Arc::downgrade(&inner);
        let handle = tokio::spawn(reader_loop(
            BufReader::with_capacity(64 * 1024, read_half),
            weak,
        ));
        *inner.reader_handle.lock().unwrap() = Some(handle);
        Self { inner }
    }

    /// Closes the client connection and wakes all pending callers.
    pub fn close(&self) {
        self.inner.shut_down("client closed");
    }

    /// Returns true if the client connection has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.state.lock().unwrap().closed
    }

    /// Sends a command request with optional text path, value, and options map.
    pub async fn call(
        &self,
        op: &str,
        path: Option<&str>,
        value: Option<Value>,
        opts: Option<Map>,
    ) -> Result<Value> {
        let req = Request {
            op: op.to_owned(),
            path: path.map(|p| RequestPath::Text(p.to_owned())),
            value: value.filter(|v| !v.is_null()),
            opts: opts.filter(|m| !m.is_empty()),
        };
        self.call_request(&req).await
    }

    /// Sends a command using a raw binary path plan (`"PI"`) or prepared handle (`"PH"`)
    /// with optional positional `params`.
    pub async fn call_plan(
        &self,
        op: &str,
        plan: &[u8],
        value: Option<Value>,
        params: Option<Vec<Value>>,
        opts: Option<Map>,
    ) -> Result<Value> {
        let mut merged_opts = opts.unwrap_or_default();
        if let Some(p) = params {
            merged_opts.insert("params".into(), Value::Array(p));
        }
        let req = Request {
            op: op.to_owned(),
            path: Some(RequestPath::Binary(plan.to_vec())),
            value: value.filter(|v| !v.is_null()),
            opts: if merged_opts.is_empty() {
                None
            } else {
                Some(merged_opts)
            },
        };
        self.call_request(&req).await
    }

    /// Prepares a path expression on this connection and returns its 6-byte `"PH"` handle.
    pub async fn prepare_path(&self, path: &str) -> Result<Vec<u8>> {
        self.call("path.prepare", Some(path), None, None)
            .await?
            .into_bytes()
    }

    /// Sends a pre-built [`Request`] and awaits its decoded response.
    pub async fn call_request(&self, request: &Request) -> Result<Value> {
        self.call_request_with_flags(request, false, self.inner.request_timeout)
            .await
    }

    /// Sends a [`Request`] with explicit `forwarded` flag and optional per-call `timeout`.
    pub async fn call_request_with_flags(
        &self,
        request: &Request,
        forwarded: bool,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        let flags = if forwarded {
            FrameFlags::FORWARDED
        } else {
            FrameFlags::NONE
        };
        let (tx, rx) = oneshot::channel();
        let id = {
            let mut state = self.inner.state.lock().unwrap();
            let id = state.alloc_id()?;
            state.pending.insert(id, tx);
            id
        };

        let frame = Frame::new(FrameType::Request, flags, id, request.encode_cbor());
        let encoded = match frame.encode() {
            Ok(bytes) => bytes,
            Err(err) => {
                self.inner.state.lock().unwrap().pending.remove(&id);
                return Err(err);
            }
        };

        if let Err(err) = self.write_all_flushed(&encoded).await {
            self.inner.state.lock().unwrap().pending.remove(&id);
            return Err(err);
        }

        let frame = match timeout {
            Some(dur) => match tokio::time::timeout(dur, rx).await {
                Ok(Ok(frame)) => frame,
                Ok(Err(_)) => return Err(self.inner.closed_error()),
                Err(_) => {
                    self.inner.state.lock().unwrap().pending.remove(&id);
                    return Err(TremulaError::Timeout);
                }
            },
            None => match rx.await {
                Ok(frame) => frame,
                Err(_) => return Err(self.inner.closed_error()),
            },
        };

        unwrap_frame(frame)
    }

    /// Sends a fire-and-forget request with the `NO_REPLY` flag (frame ID `0`).
    pub async fn send_no_reply(
        &self,
        op: &str,
        path: Option<&str>,
        value: Option<Value>,
        opts: Option<Map>,
    ) -> Result<()> {
        if self.is_closed() {
            return Err(self.inner.closed_error());
        }
        let req = Request {
            op: op.to_owned(),
            path: path.map(|p| RequestPath::Text(p.to_owned())),
            value: value.filter(|v| !v.is_null()),
            opts: opts.filter(|m| !m.is_empty()),
        };
        let frame = Frame::new(
            FrameType::Request,
            FrameFlags::NO_REPLY,
            CONNECTION_ID,
            req.encode_cbor(),
        );
        let encoded = frame.encode()?;
        self.write_all_flushed(&encoded).await
    }

    /// Sends multiple requests in pipelined coalesced writes and returns their results in order.
    pub async fn pipeline(&self, requests: &[Request]) -> Result<Vec<Value>> {
        let mut results = Vec::with_capacity(requests.len());
        for chunk in requests.chunks(MAX_PIPELINE_BATCH) {
            let chunk_results = self.pipeline_batch(chunk).await?;
            results.extend(chunk_results);
        }
        Ok(results)
    }

    async fn pipeline_batch(&self, chunk: &[Request]) -> Result<Vec<Value>> {
        let mut waiters = Vec::with_capacity(chunk.len());
        let mut buf = Vec::with_capacity(chunk.len() * 48);

        {
            let mut state = self.inner.state.lock().unwrap();
            for req in chunk {
                let id = match state.alloc_id() {
                    Ok(id) => id,
                    Err(err) => {
                        for (alloc_id, _) in waiters {
                            state.pending.remove(&alloc_id);
                        }
                        return Err(err);
                    }
                };
                let (tx, rx) = oneshot::channel();
                state.pending.insert(id, tx);
                let frame = Frame::new(FrameType::Request, FrameFlags::NONE, id, req.encode_cbor());
                if let Err(err) = frame.encode_into(&mut buf) {
                    state.pending.remove(&id);
                    for (alloc_id, _) in waiters {
                        state.pending.remove(&alloc_id);
                    }
                    return Err(err);
                }
                waiters.push((id, rx));
            }
        }

        if let Err(err) = self.write_all_flushed(&buf).await {
            self.inner
                .shut_down(format!("pipeline write interrupted: {err}"));
            return Err(err);
        }

        let mut results = Vec::with_capacity(waiters.len());
        let mut first_err: Option<TremulaError> = None;
        for (_, rx) in waiters {
            let frame = match self.inner.request_timeout {
                Some(dur) => match tokio::time::timeout(dur, rx).await {
                    Ok(Ok(f)) => f,
                    Ok(Err(_)) => return Err(self.inner.closed_error()),
                    Err(_) => return Err(TremulaError::Timeout),
                },
                None => match rx.await {
                    Ok(f) => f,
                    Err(_) => return Err(self.inner.closed_error()),
                },
            };
            match unwrap_frame(frame) {
                Ok(val) => {
                    if first_err.is_none() {
                        results.push(val);
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(results)
    }

    /// The only place that writes.
    async fn write_all_flushed(&self, bytes: &[u8]) -> Result<()> {
        let mut turn = WriteTurn {
            writer: self.inner.writer.lock().await,
            inner: &self.inner,
            unfinished: false,
        };
        // Whoever had the lock before may have left half a frame.
        if self.is_closed() {
            return Err(self.inner.closed_error());
        }
        let outcome = turn.write(bytes).await;
        if let Err(err) = &outcome {
            self.inner.shut_down(format!("write failed: {err}"));
        }
        Ok(outcome?)
    }

    // --- Live Push Subscriptions ---

    /// Watches changes at, below, or above `path` (use `"."` for the entire tree).
    pub async fn watch(&self, path: &str) -> Result<Subscription> {
        self.watch_with_buffer(path, DEFAULT_SUBSCRIPTION_BUFFER)
            .await
    }

    /// Watches `path` with an explicit local event buffer size.
    pub async fn watch_with_buffer(&self, path: &str, buffer_size: usize) -> Result<Subscription> {
        let req = Request::new("watch").with_path(path);
        self.subscribe(&req, buffer_size).await
    }

    /// Follows entries appended to a stream at `path`, replaying after `after` (use `"$"` for live only).
    pub async fn stream_follow(&self, path: &str, after: &str) -> Result<Subscription> {
        self.stream_follow_with_buffer(path, after, DEFAULT_SUBSCRIPTION_BUFFER)
            .await
    }

    /// Follows a stream with an explicit local event buffer size.
    pub async fn stream_follow_with_buffer(
        &self,
        path: &str,
        after: &str,
        buffer_size: usize,
    ) -> Result<Subscription> {
        let req = Request::new("stream.follow")
            .with_path(path)
            .with_opt("after", after);
        self.subscribe(&req, buffer_size).await
    }

    /// Opens a live query subscription that emits an `initial` result and `update` events on changes.
    pub async fn live_query(&self, query_path: &str) -> Result<Subscription> {
        self.live_query_with_buffer(query_path, DEFAULT_SUBSCRIPTION_BUFFER)
            .await
    }

    /// Opens a live query subscription with an explicit local event buffer size.
    pub async fn live_query_with_buffer(
        &self,
        query_path: &str,
        buffer_size: usize,
    ) -> Result<Subscription> {
        let req = Request::new("live_query").with_path(query_path);
        self.subscribe(&req, buffer_size).await
    }

    async fn subscribe(&self, request: &Request, buffer_size: usize) -> Result<Subscription> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let (event_tx, event_rx) = mpsc::channel(buffer_size.max(1));
        let lagged = Arc::new(AtomicBool::new(false));
        let sub_path = request.text_path().unwrap_or(".").to_owned();

        let id = {
            let mut state = self.inner.state.lock().unwrap();
            let id = state.alloc_id()?;
            state.pending.insert(id, reply_tx);
            state.subscriptions.insert(
                id,
                SubscriptionEntry {
                    tx: Some(event_tx),
                    lagged: Arc::clone(&lagged),
                },
            );
            id
        };

        let frame = Frame::new(
            FrameType::Request,
            FrameFlags::NONE,
            id,
            request.encode_cbor(),
        );
        let encoded = match frame.encode() {
            Ok(bytes) => bytes,
            Err(err) => {
                let mut state = self.inner.state.lock().unwrap();
                state.pending.remove(&id);
                state.subscriptions.remove(&id);
                return Err(err);
            }
        };

        if let Err(err) = self.write_all_flushed(&encoded).await {
            let mut state = self.inner.state.lock().unwrap();
            state.pending.remove(&id);
            state.subscriptions.remove(&id);
            return Err(err);
        }

        let reply_frame = match self.inner.request_timeout {
            Some(dur) => match tokio::time::timeout(dur, reply_rx).await {
                Ok(Ok(f)) => f,
                Ok(Err(_)) => return Err(self.inner.closed_error()),
                Err(_) => {
                    let mut state = self.inner.state.lock().unwrap();
                    state.pending.remove(&id);
                    state.subscriptions.remove(&id);
                    return Err(TremulaError::Timeout);
                }
            },
            None => match reply_rx.await {
                Ok(f) => f,
                Err(_) => return Err(self.inner.closed_error()),
            },
        };

        match unwrap_frame(reply_frame) {
            Ok(ack) => Ok(Subscription::new(id, sub_path, ack, event_rx, lagged)),
            Err(err) => {
                self.inner.state.lock().unwrap().subscriptions.remove(&id);
                Err(err)
            }
        }
    }

    /// Ends an active subscription. Returns `false` if it had already ended.
    pub async fn unsubscribe(&self, sub: &mut Subscription) -> Result<bool> {
        let id = sub.id();
        // Once it has ended, its id may belong to another subscription.
        let active = {
            let state = self.inner.state.lock().unwrap();
            state
                .subscriptions
                .get(&id)
                .is_some_and(|entry| entry.tx.is_some() && sub.has_flag(&entry.lagged))
        };
        if !active {
            sub.close_local();
            return Ok(false);
        }

        let was_active = self
            .call("unsubscribe", None, Some(Value::Int(i64::from(id))), None)
            .await?
            .into_bool()?;
        self.inner.state.lock().unwrap().subscriptions.remove(&id);
        sub.close_local();
        Ok(was_active)
    }

    // --- Connection & Server Admin ---

    pub async fn ping(&self, msg: Option<&str>) -> Result<Value> {
        self.call("ping", None, msg.map(Value::from), None).await
    }

    pub async fn hello(&self, token: Option<&str>) -> Result<Map> {
        let opts = token.map(|t| {
            let mut m = Map::new();
            m.insert("token".into(), Value::String(t.to_owned()));
            m
        });
        self.call("hello", None, None, opts).await?.into_map()
    }

    pub async fn auth(&self, token: &str) -> Result<Map> {
        self.call("auth", None, Some(Value::String(token.to_owned())), None)
            .await?
            .into_map()
    }

    pub async fn info(&self) -> Result<Map> {
        self.call("info", None, None, None).await?.into_map()
    }

    pub async fn metrics(&self) -> Result<Map> {
        self.call("metrics", None, None, None).await?.into_map()
    }

    pub async fn dbsize(&self) -> Result<i64> {
        self.call("dbsize", None, None, None).await?.into_i64()
    }

    pub async fn flush(&self) -> Result<bool> {
        self.call("flush", None, None, None).await?.into_bool()
    }

    pub async fn save(&self, all: bool) -> Result<i64> {
        let opts = if all {
            let mut m = Map::new();
            m.insert("all".into(), Value::Bool(true));
            Some(m)
        } else {
            None
        };
        self.call("save", None, None, opts).await?.into_i64()
    }

    pub async fn memory_usage(&self, path: &str) -> Result<Option<i64>> {
        match self.call("memory.usage", Some(path), None, None).await? {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_i64()?)),
        }
    }

    pub async fn memory_stats(&self) -> Result<Map> {
        self.call("memory.stats", None, None, None)
            .await?
            .into_map()
    }

    pub async fn memory_top(&self, limit: i64) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("limit".into(), Value::Int(limit));
        self.call("memory.top", None, None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn shard_set_depth(&self, prefix: &str, depth: usize) -> Result<bool> {
        self.call(
            "shard.set_depth",
            Some(prefix),
            Some(Value::Int(depth as i64)),
            None,
        )
        .await?
        .into_bool()
    }

    pub async fn shard_del_depth(&self, prefix: &str) -> Result<bool> {
        self.call("shard.del_depth", Some(prefix), None, None)
            .await?
            .into_bool()
    }

    pub async fn shard_rules(&self) -> Result<Map> {
        self.call("shard.rules", None, None, None).await?.into_map()
    }

    pub async fn shard_route(&self, path: &str) -> Result<Map> {
        self.call("shard.route", Some(path), None, None)
            .await?
            .into_map()
    }

    pub async fn shard_stats(&self) -> Result<Vec<Value>> {
        self.call("shard.stats", None, None, None)
            .await?
            .into_array()
    }

    pub async fn cluster_topology(&self) -> Result<Map> {
        self.call("cluster.topology", None, None, None)
            .await?
            .into_map()
    }

    pub async fn cluster_drain(&self, node: Option<&str>) -> Result<Map> {
        self.call("cluster.drain", None, node.map(Value::from), None)
            .await?
            .into_map()
    }

    pub async fn cluster_upgrade(&self) -> Result<Map> {
        self.call("cluster.upgrade", None, None, None)
            .await?
            .into_map()
    }

    // --- Tree Operations ---

    pub async fn get(&self, path: &str) -> Result<Value> {
        self.get_with_consistency(path, None).await
    }

    pub async fn get_with_consistency(
        &self,
        path: &str,
        consistency: Option<&str>,
    ) -> Result<Value> {
        self.call("get", Some(path), None, consistency_opts(consistency))
            .await
    }

    pub async fn get_meta(&self, path: &str) -> Result<Option<Map>> {
        self.get_meta_with_consistency(path, None).await
    }

    pub async fn get_meta_with_consistency(
        &self,
        path: &str,
        consistency: Option<&str>,
    ) -> Result<Option<Map>> {
        match self
            .call("get_meta", Some(path), None, consistency_opts(consistency))
            .await?
        {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_map()?)),
        }
    }

    pub async fn set(&self, path: &str, value: impl Into<Value>) -> Result<bool> {
        self.set_with_options(path, value, SetOptions::default())
            .await
    }

    pub async fn set_with_options(
        &self,
        path: &str,
        value: impl Into<Value>,
        opts: SetOptions,
    ) -> Result<bool> {
        self.call("set", Some(path), Some(value.into()), opts.into_map())
            .await?
            .into_bool()
    }

    pub async fn merge(&self, path: &str, value: impl Into<Value>) -> Result<bool> {
        self.merge_with_options(path, value, MergeOptions::default())
            .await
    }

    pub async fn merge_with_options(
        &self,
        path: &str,
        value: impl Into<Value>,
        opts: MergeOptions,
    ) -> Result<bool> {
        self.call("merge", Some(path), Some(value.into()), opts.into_map())
            .await?
            .into_bool()
    }

    pub async fn del(&self, path: &str) -> Result<i64> {
        self.call("del", Some(path), None, None).await?.into_i64()
    }

    pub async fn exists(&self, path: &str) -> Result<bool> {
        self.call("exists", Some(path), None, None)
            .await?
            .into_bool()
    }

    pub async fn node_type(&self, path: &str) -> Result<String> {
        self.call("type", Some(path), None, None)
            .await?
            .into_string()
    }

    pub async fn children(&self, path: Option<&str>) -> Result<Vec<String>> {
        let items = self
            .call("children", path, None, None)
            .await?
            .into_array()?;
        items.into_iter().map(Value::into_string).collect()
    }

    pub async fn incr(&self, path: &str, delta: i64) -> Result<i64> {
        let value = if delta == 1 {
            None
        } else {
            Some(Value::Int(delta))
        };
        self.call("incr", Some(path), value, None).await?.into_i64()
    }

    pub async fn decr(&self, path: &str, delta: i64) -> Result<i64> {
        let value = if delta == 1 {
            None
        } else {
            Some(Value::Int(delta))
        };
        self.call("decr", Some(path), value, None).await?.into_i64()
    }

    pub async fn incr_float(&self, path: &str, delta: f64) -> Result<f64> {
        self.call("incr_float", Some(path), Some(Value::Float(delta)), None)
            .await?
            .into_f64()
    }

    pub async fn toggle(&self, path: &str) -> Result<bool> {
        self.call("toggle", Some(path), None, None)
            .await?
            .into_bool()
    }

    pub async fn expire(&self, path: &str, opts: ExpireOptions) -> Result<bool> {
        self.call("expire", Some(path), None, opts.into_map())
            .await?
            .into_bool()
    }

    pub async fn persist(&self, path: &str) -> Result<bool> {
        self.call("persist", Some(path), None, None)
            .await?
            .into_bool()
    }

    pub async fn touch(&self, path: &str) -> Result<bool> {
        self.call("touch", Some(path), None, None)
            .await?
            .into_bool()
    }

    pub async fn pttl(&self, path: &str) -> Result<i64> {
        self.call("pttl", Some(path), None, None).await?.into_i64()
    }

    pub async fn ttl(&self, path: &str) -> Result<i64> {
        let ms = self.pttl(path).await?;
        Ok(if ms < 0 { ms } else { (ms + 500) / 1000 })
    }

    pub async fn batch(
        &self,
        ops: &[Request],
        guards: &[BatchGuard],
        path: Option<&str>,
        consistency: Option<&str>,
    ) -> Result<Map> {
        let mut opts = consistency_opts(consistency).unwrap_or_default();
        if !guards.is_empty() {
            opts.insert(
                "guards".into(),
                Value::Array(guards.iter().map(BatchGuard::to_value).collect()),
            );
        }
        let op_values: Vec<Value> = ops.iter().map(Request::to_value).collect();
        self.call(
            "batch",
            path,
            Some(Value::Array(op_values)),
            if opts.is_empty() { None } else { Some(opts) },
        )
        .await?
        .into_map()
    }

    // --- Leases ---

    pub async fn lease_acquire(&self, path: &str, ttl_ms: i64, owner: &str) -> Result<Map> {
        let mut opts = Map::new();
        opts.insert("ttl_ms".into(), Value::Int(ttl_ms));
        self.call(
            "lease.acquire",
            Some(path),
            Some(Value::String(owner.to_owned())),
            Some(opts),
        )
        .await?
        .into_map()
    }

    pub async fn lease_renew(&self, path: &str, fence: i64, ttl_ms: i64) -> Result<Map> {
        let mut opts = Map::new();
        opts.insert("ttl_ms".into(), Value::Int(ttl_ms));
        self.call(
            "lease.renew",
            Some(path),
            Some(Value::Int(fence)),
            Some(opts),
        )
        .await?
        .into_map()
    }

    pub async fn lease_release(&self, path: &str, fence: i64) -> Result<bool> {
        self.call("lease.release", Some(path), Some(Value::Int(fence)), None)
            .await?
            .into_bool()
    }

    // --- Lists ---

    pub async fn list_push(&self, path: &str, values: Vec<Value>, left: bool) -> Result<i64> {
        let opts = if left {
            let mut m = Map::new();
            m.insert("left".into(), Value::Bool(true));
            Some(m)
        } else {
            None
        };
        self.call("list.push", Some(path), Some(Value::Array(values)), opts)
            .await?
            .into_i64()
    }

    pub async fn list_pop(&self, path: &str, left: bool) -> Result<Value> {
        let opts = if left {
            let mut m = Map::new();
            m.insert("left".into(), Value::Bool(true));
            Some(m)
        } else {
            None
        };
        self.call("list.pop", Some(path), None, opts).await
    }

    pub async fn list_range(&self, path: &str, start: i64, stop: i64) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("start".into(), Value::Int(start));
        opts.insert("stop".into(), Value::Int(stop));
        self.call("list.range", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn list_len(&self, path: &str) -> Result<i64> {
        self.call("list.len", Some(path), None, None)
            .await?
            .into_i64()
    }

    // --- Sets ---

    pub async fn set_add(&self, path: &str, members: Vec<Value>) -> Result<i64> {
        self.call("set.add", Some(path), Some(Value::Array(members)), None)
            .await?
            .into_i64()
    }

    pub async fn set_rem(&self, path: &str, members: Vec<Value>) -> Result<i64> {
        self.call("set.rem", Some(path), Some(Value::Array(members)), None)
            .await?
            .into_i64()
    }

    pub async fn set_members(&self, path: &str) -> Result<Vec<Value>> {
        self.call("set.members", Some(path), None, None)
            .await?
            .into_set()
    }

    pub async fn set_is_member(&self, path: &str, member: impl Into<Value>) -> Result<bool> {
        self.call("set.is_member", Some(path), Some(member.into()), None)
            .await?
            .into_bool()
    }

    pub async fn set_card(&self, path: &str) -> Result<i64> {
        self.call("set.card", Some(path), None, None)
            .await?
            .into_i64()
    }

    // --- Sorted Sets ---

    pub async fn zset_add(&self, path: &str, entries: Vec<(Value, f64)>) -> Result<i64> {
        let pairs: Vec<Value> = entries
            .into_iter()
            .map(|(m, s)| Value::Array(vec![m, Value::Float(s)]))
            .collect();
        self.call("zset.add", Some(path), Some(Value::Array(pairs)), None)
            .await?
            .into_i64()
    }

    pub async fn zset_rem(&self, path: &str, members: Vec<Value>) -> Result<i64> {
        self.call("zset.rem", Some(path), Some(Value::Array(members)), None)
            .await?
            .into_i64()
    }

    pub async fn zset_score(&self, path: &str, member: impl Into<Value>) -> Result<Option<f64>> {
        match self
            .call("zset.score", Some(path), Some(member.into()), None)
            .await?
        {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_f64()?)),
        }
    }

    pub async fn zset_rank(
        &self,
        path: &str,
        member: impl Into<Value>,
        reverse: bool,
    ) -> Result<Option<i64>> {
        let mut opts = Map::new();
        opts.insert("reverse".into(), Value::Bool(reverse));
        match self
            .call("zset.rank", Some(path), Some(member.into()), Some(opts))
            .await?
        {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_i64()?)),
        }
    }

    pub async fn zset_range(
        &self,
        path: &str,
        start: i64,
        stop: i64,
        reverse: bool,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("start".into(), Value::Int(start));
        opts.insert("stop".into(), Value::Int(stop));
        opts.insert("reverse".into(), Value::Bool(reverse));
        self.call("zset.range", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn zset_range_by_score(
        &self,
        path: &str,
        min: Option<f64>,
        max: Option<f64>,
        limit: Option<i64>,
        reverse: bool,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        if let Some(v) = min {
            opts.insert("min".into(), Value::Float(v));
        }
        if let Some(v) = max {
            opts.insert("max".into(), Value::Float(v));
        }
        if let Some(v) = limit {
            opts.insert("limit".into(), Value::Int(v));
        }
        opts.insert("reverse".into(), Value::Bool(reverse));
        self.call("zset.range_by_score", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn zset_incr(&self, path: &str, member: impl Into<Value>, delta: f64) -> Result<f64> {
        let mut opts = Map::new();
        opts.insert("delta".into(), Value::Float(delta));
        self.call("zset.incr", Some(path), Some(member.into()), Some(opts))
            .await?
            .into_f64()
    }

    pub async fn zset_card(&self, path: &str) -> Result<i64> {
        self.call("zset.card", Some(path), None, None)
            .await?
            .into_i64()
    }

    pub async fn zset_pop_min(&self, path: &str, count: Option<i64>) -> Result<Vec<Value>> {
        let opts = count.map(|c| {
            let mut m = Map::new();
            m.insert("count".into(), Value::Int(c));
            m
        });
        self.call("zset.pop_min", Some(path), None, opts)
            .await?
            .into_array()
    }

    pub async fn zset_pop_max(&self, path: &str, count: Option<i64>) -> Result<Vec<Value>> {
        let opts = count.map(|c| {
            let mut m = Map::new();
            m.insert("count".into(), Value::Int(c));
            m
        });
        self.call("zset.pop_max", Some(path), None, opts)
            .await?
            .into_array()
    }

    // --- Streams ---

    pub async fn stream_add(
        &self,
        path: &str,
        payload: Option<Value>,
        opts: StreamAddOptions,
    ) -> Result<String> {
        self.call("stream.add", Some(path), payload, opts.into_map())
            .await?
            .into_string()
    }

    pub async fn stream_range(
        &self,
        path: &str,
        start: &str,
        end: &str,
        count: Option<i64>,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("start".into(), Value::String(start.to_owned()));
        opts.insert("end".into(), Value::String(end.to_owned()));
        if let Some(c) = count {
            opts.insert("count".into(), Value::Int(c));
        }
        self.call("stream.range", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn stream_len(&self, path: &str) -> Result<i64> {
        self.call("stream.len", Some(path), None, None)
            .await?
            .into_i64()
    }

    pub async fn stream_trim(
        &self,
        path: &str,
        max_len: Option<i64>,
        max_age_ms: Option<i64>,
    ) -> Result<i64> {
        let mut opts = Map::new();
        if let Some(v) = max_len {
            opts.insert("max_len".into(), Value::Int(v));
        }
        if let Some(v) = max_age_ms {
            opts.insert("max_age_ms".into(), Value::Int(v));
        }
        self.call(
            "stream.trim",
            Some(path),
            None,
            if opts.is_empty() { None } else { Some(opts) },
        )
        .await?
        .into_i64()
    }

    pub async fn stream_group_create(
        &self,
        path: &str,
        group: &str,
        start: &str,
        mkstream: bool,
    ) -> Result<bool> {
        let mut opts = Map::new();
        opts.insert("group".into(), Value::String(group.to_owned()));
        opts.insert("start".into(), Value::String(start.to_owned()));
        if !mkstream {
            opts.insert("mkstream".into(), Value::Bool(false));
        }
        self.call("stream.group.create", Some(path), None, Some(opts))
            .await?
            .into_bool()
    }

    pub async fn stream_group_read(
        &self,
        path: &str,
        group: &str,
        consumer: &str,
        count: i64,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("group".into(), Value::String(group.to_owned()));
        opts.insert("consumer".into(), Value::String(consumer.to_owned()));
        opts.insert("count".into(), Value::Int(count));
        self.call("stream.group.read", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn stream_group_ack(&self, path: &str, group: &str, ids: &[&str]) -> Result<i64> {
        let mut opts = Map::new();
        opts.insert("group".into(), Value::String(group.to_owned()));
        let arr: Vec<Value> = ids.iter().map(|s| Value::String((*s).to_owned())).collect();
        self.call(
            "stream.group.ack",
            Some(path),
            Some(Value::Array(arr)),
            Some(opts),
        )
        .await?
        .into_i64()
    }

    pub async fn stream_group_pending(
        &self,
        path: &str,
        group: &str,
        consumer: Option<&str>,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("group".into(), Value::String(group.to_owned()));
        if let Some(c) = consumer {
            opts.insert("consumer".into(), Value::String(c.to_owned()));
        }
        self.call("stream.group.pending", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    // --- Bloom, HLL, Time Series, Bitmaps ---

    pub async fn bloom_add(
        &self,
        path: &str,
        items: Vec<Value>,
        capacity: Option<i64>,
        error_rate: Option<f64>,
    ) -> Result<i64> {
        let mut opts = Map::new();
        if let Some(c) = capacity {
            opts.insert("capacity".into(), Value::Int(c));
        }
        if let Some(e) = error_rate {
            opts.insert("error_rate".into(), Value::Float(e));
        }
        self.call(
            "bloom.add",
            Some(path),
            Some(Value::Array(items)),
            if opts.is_empty() { None } else { Some(opts) },
        )
        .await?
        .into_i64()
    }

    pub async fn bloom_exists(&self, path: &str, item: impl Into<Value>) -> Result<bool> {
        self.call("bloom.exists", Some(path), Some(item.into()), None)
            .await?
            .into_bool()
    }

    pub async fn bloom_info(&self, path: &str) -> Result<Option<Map>> {
        match self.call("bloom.info", Some(path), None, None).await? {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_map()?)),
        }
    }

    pub async fn hll_add(&self, path: &str, items: Vec<Value>) -> Result<bool> {
        self.call("hll.add", Some(path), Some(Value::Array(items)), None)
            .await?
            .into_bool()
    }

    pub async fn hll_count(&self, path: &str) -> Result<i64> {
        self.call("hll.count", Some(path), None, None)
            .await?
            .into_i64()
    }

    pub async fn hll_merge(&self, path: &str, sources: &[&str]) -> Result<i64> {
        let mut opts = Map::new();
        opts.insert(
            "sources".into(),
            Value::Array(
                sources
                    .iter()
                    .map(|s| Value::String((*s).to_owned()))
                    .collect(),
            ),
        );
        self.call("hll.merge", Some(path), None, Some(opts))
            .await?
            .into_i64()
    }

    pub async fn ts_add(&self, path: &str, value: f64, opts: TsAddOptions) -> Result<Vec<Value>> {
        self.call(
            "ts.add",
            Some(path),
            Some(Value::Float(value)),
            opts.into_map(),
        )
        .await?
        .into_array()
    }

    pub async fn ts_range(
        &self,
        path: &str,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        if let Some(v) = from_ms {
            opts.insert("from_ms".into(), Value::Int(v));
        }
        if let Some(v) = to_ms {
            opts.insert("to_ms".into(), Value::Int(v));
        }
        self.call(
            "ts.range",
            Some(path),
            None,
            if opts.is_empty() { None } else { Some(opts) },
        )
        .await?
        .into_array()
    }

    pub async fn ts_latest(&self, path: &str) -> Result<Option<Vec<Value>>> {
        match self.call("ts.latest", Some(path), None, None).await? {
            Value::Null => Ok(None),
            other => Ok(Some(other.into_array()?)),
        }
    }

    pub async fn ts_aggregate(
        &self,
        path: &str,
        agg: &str,
        bucket_ms: i64,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> Result<Vec<Value>> {
        let mut opts = Map::new();
        opts.insert("agg".into(), Value::String(agg.to_owned()));
        opts.insert("bucket_ms".into(), Value::Int(bucket_ms));
        if let Some(v) = from_ms {
            opts.insert("from_ms".into(), Value::Int(v));
        }
        if let Some(v) = to_ms {
            opts.insert("to_ms".into(), Value::Int(v));
        }
        self.call("ts.aggregate", Some(path), None, Some(opts))
            .await?
            .into_array()
    }

    pub async fn ts_len(&self, path: &str) -> Result<i64> {
        self.call("ts.len", Some(path), None, None)
            .await?
            .into_i64()
    }

    pub async fn bit_get(&self, path: &str, offset: i64) -> Result<i64> {
        let mut opts = Map::new();
        opts.insert("offset".into(), Value::Int(offset));
        self.call("bit.get", Some(path), None, Some(opts))
            .await?
            .into_i64()
    }

    pub async fn bit_set(&self, path: &str, offset: i64, value: i64) -> Result<i64> {
        let mut opts = Map::new();
        opts.insert("offset".into(), Value::Int(offset));
        self.call("bit.set", Some(path), Some(Value::Int(value)), Some(opts))
            .await?
            .into_i64()
    }

    pub async fn bit_count(&self, path: &str, start: Option<i64>, end: Option<i64>) -> Result<i64> {
        let mut opts = Map::new();
        if let Some(v) = start {
            opts.insert("start".into(), Value::Int(v));
        }
        if let Some(v) = end {
            opts.insert("end".into(), Value::Int(v));
        }
        self.call(
            "bit.count",
            Some(path),
            None,
            if opts.is_empty() { None } else { Some(opts) },
        )
        .await?
        .into_i64()
    }

    pub async fn bit_op(&self, path: &str, op: &str, sources: &[&str]) -> Result<i64> {
        let mut opts = Map::new();
        opts.insert("op".into(), Value::String(op.to_owned()));
        opts.insert(
            "sources".into(),
            Value::Array(
                sources
                    .iter()
                    .map(|s| Value::String((*s).to_owned()))
                    .collect(),
            ),
        );
        self.call("bit.op", Some(path), None, Some(opts))
            .await?
            .into_i64()
    }

    // --- Secondary Indexes ---

    pub async fn index_create(&self, name: &str, prefix: &str, field: &str) -> Result<Map> {
        let mut opts = Map::new();
        opts.insert("name".into(), Value::String(name.to_owned()));
        opts.insert("field".into(), Value::String(field.to_owned()));
        self.call("index.create", Some(prefix), None, Some(opts))
            .await?
            .into_map()
    }

    pub async fn index_drop(&self, name: &str) -> Result<bool> {
        let mut opts = Map::new();
        opts.insert("name".into(), Value::String(name.to_owned()));
        self.call("index.drop", None, None, Some(opts))
            .await?
            .into_bool()
    }

    pub async fn index_list(&self) -> Result<Vec<Value>> {
        self.call("index.list", None, None, None)
            .await?
            .into_array()
    }

    pub async fn index_query(
        &self,
        name: &str,
        value: impl Into<Value>,
        include_values: bool,
    ) -> Result<Value> {
        let mut opts = Map::new();
        opts.insert("name".into(), Value::String(name.to_owned()));
        if include_values {
            opts.insert("include_values".into(), Value::Bool(true));
        }
        self.call("index.query", None, Some(value.into()), Some(opts))
            .await
    }
}

pub(crate) fn consistency_opts(consistency: Option<&str>) -> Option<Map> {
    consistency.map(|c| {
        let mut m = Map::new();
        m.insert("consistency".into(), Value::String(c.to_owned()));
        m
    })
}

fn unwrap_frame(frame: Frame) -> Result<Value> {
    match frame.frame_type {
        FrameType::Response => decode_value(&frame.payload),
        FrameType::Error => Err(decode_error(&frame.payload)?),
        other => Err(TremulaError::Protocol(format!(
            "unexpected frame type {other:?} in response waiter"
        ))),
    }
}

async fn reader_loop<R: AsyncRead + Unpin>(mut reader: BufReader<R>, weak: Weak<ClientInner>) {
    loop {
        let frame = match Frame::read_async(&mut reader).await {
            Ok(f) => f,
            Err(err) => {
                if let Some(inner) = weak.upgrade() {
                    inner.shut_down(format!("{err}"));
                }
                return;
            }
        };

        let Some(inner) = weak.upgrade() else {
            return;
        };

        match frame.frame_type {
            FrameType::Response | FrameType::Error => {
                if frame.id == CONNECTION_ID {
                    let msg = decode_error(&frame.payload)
                        .map(|e| e.to_string())
                        .unwrap_or_else(|e| e.to_string());
                    inner.shut_down(format!("server closed connection: {msg}"));
                    return;
                }
                let sender = inner.state.lock().unwrap().pending.remove(&frame.id);
                if let Some(tx) = sender {
                    let _ = tx.send(frame);
                }
            }
            FrameType::Push => {
                let end_of_stream = frame.flags.contains(FrameFlags::END_OF_STREAM);
                let value = match decode_value(&frame.payload) {
                    Ok(v) => v,
                    Err(err) => {
                        inner.shut_down(format!("invalid push payload: {err}"));
                        return;
                    }
                };

                let mut should_unsubscribe = false;
                {
                    let mut state = inner.state.lock().unwrap();
                    if let Some(entry) = state.subscriptions.get_mut(&frame.id) {
                        if let Some(Err(err)) = entry.tx.as_ref().map(|tx| tx.try_send(value)) {
                            if matches!(err, mpsc::error::TrySendError::Full(_)) {
                                entry.lagged.store(true, Ordering::Release);
                            }
                            entry.tx = None;
                            should_unsubscribe = !end_of_stream;
                        }
                    }
                    if end_of_stream {
                        state.subscriptions.remove(&frame.id);
                    }
                }

                if should_unsubscribe {
                    let client = Client { inner };
                    let sub_id = frame.id;
                    tokio::spawn(async move {
                        let request = Request::new("unsubscribe").with_value(i64::from(sub_id));
                        if client.call_request(&request).await.is_ok() {
                            let mut state = client.inner.state.lock().unwrap();
                            state.subscriptions.remove(&sub_id);
                        }
                    });
                }
            }
            FrameType::Request => {
                inner.shut_down("unexpected Request frame from server");
                return;
            }
        }
    }
}

fn build_tls_connector(tls: &TlsConfig) -> Result<tokio_rustls::TlsConnector> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(pem) = &tls.ca_cert_pem {
        let mut cursor = Cursor::new(pem.as_slice());
        for cert in rustls_pemfile::certs(&mut cursor) {
            let cert = cert.map_err(|e| {
                TremulaError::Protocol(format!("failed to parse CA certificate PEM: {e}"))
            })?;
            root_store.add(cert).map_err(|e| {
                TremulaError::Protocol(format!("failed to add CA certificate to store: {e}"))
            })?;
        }
    }

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| TremulaError::Protocol(format!("TLS configuration error: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}
