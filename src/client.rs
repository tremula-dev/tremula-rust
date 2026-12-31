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
use crate::frame::{Frame, FrameFlags, FrameType, Request, CONNECTION_ID};
use crate::identified::{IdentifiedClient, Identity};
use crate::operations::plain_request;
use crate::subscription::Subscription;
use crate::value::{Map, Value};

/// Default Tremula server port.
pub const DEFAULT_PORT: u16 = 7420;
/// Maximum number of requests encoded in a single pipelined batch.
pub const MAX_PIPELINE_BATCH: usize = 16_384;
/// The least that operations which change plugins or check all data get, whatever the timeout for requests is.
const SLOW_OPERATION_TIMEOUT: Duration = Duration::from_secs(120);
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

    /// Changes of plugins, and `gate.check`, get at least two minutes, because they can take that long.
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

/// Options for [`Client::plugin_attach`]. What isn't given isn't sent, and stays as it is for a plugin that is
/// attached already, also with a new component.
#[derive(Debug, Clone, Default)]
pub struct PluginAttachOptions {
    pub component: Option<String>,
    pub settings: Option<String>,
    pub report: Option<bool>,
    pub instructions: Option<i64>,
    pub isolated: Option<bool>,
    pub force: bool,
}

impl PluginAttachOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// The hash of the component, from [`Client::plugin_put`].
    pub fn component(mut self, digest: impl Into<String>) -> Self {
        self.component = Some(digest.into());
        self
    }

    /// The hash of the settings, from [`Client::plugin_put`]. An empty text removes them.
    pub fn settings(mut self, digest: impl Into<String>) -> Self {
        self.settings = Some(digest.into());
        self
    }

    /// Whether a gate only counts what it would refuse, instead of refusing it.
    pub fn report(mut self, report: bool) -> Self {
        self.report = Some(report);
        self
    }

    /// How many instructions a call may take.
    pub fn instructions(mut self, instructions: i64) -> Self {
        self.instructions = Some(instructions);
        self
    }

    /// Whether each call gets a memory of its own, which is slow.
    pub fn isolated(mut self, isolated: bool) -> Self {
        self.isolated = Some(isolated);
        self
    }

    /// Whether to go on although something that is there already would be refused.
    pub fn force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }

    pub(crate) fn on(self, request: Request) -> Request {
        let mode = |report| if report { "report" } else { "enforce" };
        request
            .with_opt("component", self.component)
            .with_opt("settings", self.settings)
            .with_opt("mode", self.report.map(mode))
            .with_opt("instructions", self.instructions)
            .with_opt("isolated", self.isolated)
            .with_opt("force", self.force.then_some(true))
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

/// Ids that nobody can answer yet. They are free again if the caller gives up before anything was written. After that
/// they stay taken until the reply is there, however late, so that nobody else gets it.
struct UnsentIds<'a> {
    inner: &'a ClientInner,
    ids: Vec<u16>,
}

impl Drop for UnsentIds<'_> {
    fn drop(&mut self) {
        if self.ids.is_empty() {
            return;
        }
        let mut state = self.inner.state.lock().unwrap();
        for id in &self.ids {
            state.pending.remove(id);
            state.subscriptions.remove(id);
        }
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
    async fn write(&mut self, bytes: &[u8], unsent: &mut Vec<u16>) -> std::io::Result<()> {
        let mut written = 0;
        while written < bytes.len() {
            // If this is given up, it has written nothing.
            let count = self.writer.write(&bytes[written..]).await?;
            if count == 0 {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            written += count;
            unsent.clear();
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

    /// This client on behalf of somebody who uses the application, such as `tremula_map! { "user" => 17 }`. What that
    /// means is up to the gates (see `guides/GATES.md` of the server). It uses the same connection.
    ///
    /// Fails if there is no identity: a request without one is from the application itself, which may do everything
    /// that its token allows.
    ///
    /// ```no_run
    /// # async fn example(client: tremula::Client, user_id: Option<i64>) -> tremula::Result<()> {
    /// client.with_identity(user_id)?.get("orders.17").await?;
    /// # Ok(()) }
    /// ```
    pub fn with_identity(&self, identity: impl Into<Value>) -> Result<IdentifiedClient> {
        let identity = Identity::new(identity.into())?;
        Ok(IdentifiedClient::new(self.clone(), identity))
    }

    /// Closes the client connection and wakes all pending callers.
    pub fn close(&self) {
        self.inner.shut_down("client closed");
    }

    /// Returns true if the client connection has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.state.lock().unwrap().closed
    }

    /// Sends a pre-built [`Request`] and awaits its decoded response.
    pub async fn call_request(&self, request: &Request) -> Result<Value> {
        self.call_request_with_flags(request, false, self.timeout_for(request))
            .await
    }

    /// Some operations wait for all nodes, or look at everything there is, and must not count as broken until then.
    fn timeout_for(&self, request: &Request) -> Option<Duration> {
        let timeout = self.inner.request_timeout?;
        Some(match request.op.as_str() {
            "gate.check" | "plugin.attach" | "plugin.detach" | "plugin.prune" => {
                timeout.max(SLOW_OPERATION_TIMEOUT)
            }
            _ => timeout,
        })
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

        self.write_all_flushed(&encoded, vec![id]).await?;

        let frame = match timeout {
            Some(dur) => match tokio::time::timeout(dur, rx).await {
                Ok(Ok(frame)) => frame,
                Ok(Err(_)) => return Err(self.inner.closed_error()),
                Err(_) => return Err(TremulaError::Timeout),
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
        self.send_unanswered(&plain_request(op, path, value, opts))
            .await
    }

    pub(crate) async fn send_unanswered(&self, request: &Request) -> Result<()> {
        if self.is_closed() {
            return Err(self.inner.closed_error());
        }
        let frame = Frame::new(
            FrameType::Request,
            FrameFlags::NO_REPLY,
            CONNECTION_ID,
            request.encode_cbor(),
        );
        let encoded = frame.encode()?;
        self.write_all_flushed(&encoded, Vec::new()).await
    }

    /// Sends multiple requests in pipelined coalesced writes and returns their results in order.
    pub async fn pipeline(&self, requests: &[Request]) -> Result<Vec<Value>> {
        self.pipeline_each(requests).await?.into_iter().collect()
    }

    /// Like `pipeline`, with the outcome of each request. If this fails as a whole, none of them was sent.
    pub(crate) async fn pipeline_each(&self, requests: &[Request]) -> Result<Vec<Result<Value>>> {
        let mut results = Vec::with_capacity(requests.len());
        for chunk in requests.chunks(MAX_PIPELINE_BATCH) {
            match self.pipeline_batch(chunk).await {
                Ok(more) => results.extend(more),
                Err(err) if results.is_empty() => return Err(err),
                Err(err) => {
                    let reason = err.to_string();
                    results.push(Err(err));
                    let closed = || Err(TremulaError::Closed(reason.clone()));
                    results.resize_with(requests.len(), closed);
                    break;
                }
            }
        }
        Ok(results)
    }

    async fn pipeline_batch(&self, chunk: &[Request]) -> Result<Vec<Result<Value>>> {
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

        let ids = waiters.iter().map(|(id, _)| *id).collect();
        if let Err(err) = self.write_all_flushed(&buf, ids).await {
            // Everybody who waits is told by this.
            self.inner
                .shut_down(format!("pipeline write interrupted: {err}"));
        }

        let mut results = Vec::with_capacity(waiters.len());
        let mut late = false;
        for (request, (_, rx)) in chunk.iter().zip(waiters) {
            let frame = match self.timeout_for(request) {
                Some(dur) => {
                    let dur = if late { Duration::ZERO } else { dur };
                    match tokio::time::timeout(dur, rx).await {
                        Ok(reply) => reply.map_err(|_| self.inner.closed_error()),
                        Err(_) => {
                            late = true;
                            Err(TremulaError::Timeout)
                        }
                    }
                }
                None => rx.await.map_err(|_| self.inner.closed_error()),
            };
            results.push(frame.and_then(unwrap_frame));
        }
        Ok(results)
    }

    /// The only place that writes.
    async fn write_all_flushed(&self, bytes: &[u8], ids: Vec<u16>) -> Result<()> {
        let mut unsent = UnsentIds {
            inner: &self.inner,
            ids,
        };
        let mut turn = WriteTurn {
            writer: self.inner.writer.lock().await,
            inner: &self.inner,
            unfinished: false,
        };
        // Whoever had the lock before may have left half a frame.
        if self.is_closed() {
            return Err(self.inner.closed_error());
        }
        let outcome = turn.write(bytes, &mut unsent.ids).await;
        if let Err(err) = &outcome {
            self.inner.shut_down(format!("write failed: {err}"));
        }
        Ok(outcome?)
    }

    // --- Live Push Subscriptions ---

    pub(crate) async fn subscribe(
        &self,
        request: Request,
        buffer_size: usize,
    ) -> Result<Subscription> {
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

        self.write_all_flushed(&encoded, vec![id]).await?;

        let reply_frame = match self.inner.request_timeout {
            Some(dur) => match tokio::time::timeout(dur, reply_rx).await {
                Ok(Ok(f)) => f,
                Ok(Err(_)) => return Err(self.inner.closed_error()),
                // If the server has it nevertheless, it is ended with the first event.
                Err(_) => return Err(TremulaError::Timeout),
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
            .send(Request::new("unsubscribe").with_value(i64::from(id)))
            .await?
            .into_bool()?;
        self.inner.state.lock().unwrap().subscriptions.remove(&id);
        sub.close_local();
        Ok(was_active)
    }

    // --- Handshake ---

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

    pub(crate) async fn send(&self, request: Request) -> Result<Value> {
        self.call_request(&request).await
    }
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
                let mut state = inner.state.lock().unwrap();
                if let Some(tx) = state.pending.remove(&frame.id) {
                    if let Err(frame) = tx.send(frame) {
                        if frame.frame_type == FrameType::Error {
                            // There is no subscription after all, and nobody left to notice.
                            state.subscriptions.remove(&frame.id);
                        }
                    }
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
