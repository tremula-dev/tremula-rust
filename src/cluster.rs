use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{watch, Mutex as AsyncMutex};
use tokio::task::JoinSet;

use crate::client::{Client, ClientConfig, TlsConfig};
use crate::error::{Result, TremulaError};
use crate::frame::Request;
use crate::identified::{IdentifiedClusterClient, Identity};
use crate::router::{ShardRouter, DEFAULT_SLOTS};
use crate::value::{Map, Value};

/// Duration (in ms) after writing to a slot during which reads of that slot stick to its primary.
pub const READ_YOUR_WRITES_MS: i64 = 1_500;
const READ_ATTEMPTS: usize = 8;
const AVOID_MS: i64 = 1_000;
const HEDGE_MS: u64 = 25;
const TOPOLOGY_TIMEOUT: Duration = Duration::from_secs(5);
const PATIENCE_MS: u64 = 40;
const MAX_REFRESH_BACKOFF_MS: u64 = 1_000;

/// Returns `true` if `op` is a mutating Tremula operation that requires a `write_id` in cluster mode.
pub fn is_write_op(op: &str) -> bool {
    matches!(
        op,
        "set"
            | "merge"
            | "del"
            | "incr"
            | "decr"
            | "incr_float"
            | "toggle"
            | "expire"
            | "persist"
            | "touch"
            | "batch"
            | "flush"
            | "lease.acquire"
            | "lease.renew"
            | "lease.release"
            | "list.push"
            | "list.pop"
            | "set.add"
            | "set.rem"
            | "stream.add"
            | "stream.trim"
            | "stream.group.create"
            | "stream.group.read"
            | "stream.group.ack"
            | "zset.add"
            | "zset.rem"
            | "zset.incr"
            | "zset.pop_min"
            | "zset.pop_max"
            | "bloom.add"
            | "hll.add"
            | "hll.merge"
            | "ts.add"
            | "bit.set"
            | "bit.op"
            | "call"
    )
}

/// Whether a request may be sent again although it may have been carried out. Going back to the former version of a
/// plugin twice would lead to the version that somebody wanted to get rid of.
fn is_repeatable(request: &Request) -> bool {
    let former = request.opts.as_ref().and_then(|opts| opts.get("former"));
    request.op != "plugin.attach" || matches!(former, None | Some(Value::Null | Value::Bool(false)))
}

/// In a pipeline, these all go to the same node, because their order matters.
fn is_about_plugins(request: &Request) -> bool {
    request.op.starts_with("plugin.")
}

/// These are never repeated in a pipeline once they may have been carried out. Otherwise one that failed could undo
/// another one behind it that didn't.
fn changes_plugins(request: &Request) -> bool {
    matches!(
        request.op.as_str(),
        "plugin.attach" | "plugin.detach" | "plugin.prune"
    )
}

fn first(values: Vec<Value>) -> Value {
    values.into_iter().next().unwrap_or(Value::Null)
}

/// Why a node has no results for a group of requests.
struct GroupError {
    error: TremulaError,
    /// False only if none of them can have arrived.
    maybe_sent: bool,
}

/// Idempotency token `[session, number, oldest]` attached to cluster writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteId {
    pub session: String,
    pub number: i64,
    pub oldest: i64,
}

impl WriteId {
    /// Encodes this write ID as a 3-element CBOR array `[session, number, oldest]`.
    pub fn to_value(&self) -> Value {
        Value::Array(vec![
            Value::String(self.session.clone()),
            Value::Int(self.number),
            Value::Int(self.oldest),
        ])
    }

    /// Returns a cloned [`Request`] with `opts["write_id"]` attached.
    pub fn attach(&self, request: &Request) -> Request {
        let mut req = request.clone();
        req.opts
            .get_or_insert_with(Map::new)
            .insert("write_id".into(), self.to_value());
        req
    }
}

/// Per-slot monotonic [`WriteId`] allocator tracking the oldest unanswered write number.
#[derive(Debug)]
pub struct WriteIdTracker {
    session: String,
    state: StdMutex<WriteIdState>,
}

#[derive(Debug)]
struct WriteIdState {
    next_number: i64,
    unanswered: BTreeSet<i64>,
}

impl WriteIdTracker {
    pub fn new(session: impl Into<String>) -> Self {
        Self {
            session: session.into(),
            state: StdMutex::new(WriteIdState {
                next_number: 0,
                unanswered: BTreeSet::new(),
            }),
        }
    }

    /// Allocates the next monotonic write ID and records it as unanswered.
    pub fn take(&self) -> WriteId {
        let mut state = self.state.lock().unwrap();
        state.next_number += 1;
        let number = state.next_number;
        state.unanswered.insert(number);
        let oldest = *state.unanswered.first().unwrap();
        WriteId {
            session: self.session.clone(),
            number,
            oldest,
        }
    }

    /// Marks a write ID as answered so `oldest` can advance.
    pub fn answered(&self, id: &WriteId) {
        let mut state = self.state.lock().unwrap();
        state.unanswered.remove(&id.number);
    }

    /// Returns the number of currently unanswered writes for this session.
    pub fn unanswered_count(&self) -> usize {
        self.state.lock().unwrap().unanswered.len()
    }
}

/// Metadata for a node reported by `cluster.topology`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    pub id: String,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub tls_name: Option<String>,
    pub leaving: bool,
    pub suspended: bool,
    pub version: String,
    pub formats: (i32, i32),
}

impl NodeInfo {
    fn from_value(id: String, value: &Value) -> Result<Self> {
        let map = value
            .as_map()
            .ok_or_else(|| TremulaError::Protocol("topology node entry must be a map".into()))?;
        let name = map
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or(&id)
            .to_owned();
        let host = map
            .get("host")
            .and_then(Value::as_str)
            .ok_or_else(|| TremulaError::Protocol("topology node missing host".into()))?
            .to_owned();
        let port = map
            .get("port")
            .and_then(Value::as_i64)
            .and_then(|p| u16::try_from(p).ok())
            .ok_or_else(|| TremulaError::Protocol("topology node missing valid port".into()))?;
        let tls_name = map
            .get("tls_name")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let leaving = map.get("leaving").and_then(Value::as_bool).unwrap_or(false);
        let suspended = map
            .get("suspended")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let version = map
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let formats = match map.get("formats").and_then(Value::as_array) {
            Some(arr) if arr.len() == 2 => (
                arr[0].as_i64().unwrap_or(1) as i32,
                arr[1].as_i64().unwrap_or(1) as i32,
            ),
            _ => (1, 1),
        };
        Ok(Self {
            id,
            name,
            host,
            port,
            tls_name,
            leaving,
            suspended,
            version,
            formats,
        })
    }
}

/// Configuration for connecting a topology-aware [`ClusterClient`].
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub seeds: Vec<(String, u16)>,
    pub token: Option<String>,
    pub tls: Option<TlsConfig>,
    pub write_timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

impl ClusterConfig {
    pub fn new(seeds: Vec<(String, u16)>) -> Self {
        Self {
            seeds,
            token: None,
            tls: None,
            write_timeout: None,
            connect_timeout: Some(Duration::from_secs(5)),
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

    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = Some(timeout);
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }
}

#[derive(Debug, Clone)]
struct SlotPlacement {
    primary: Option<String>,
    copies: Vec<String>,
}

struct TopologySnapshot {
    epoch: i64,
    router: ShardRouter,
    nodes: HashMap<String, NodeInfo>,
    node_list: Vec<NodeInfo>,
    slots: Vec<SlotPlacement>,
    written: Arc<Vec<AtomicI64>>,
}

impl TopologySnapshot {
    fn mark_written(&self, slot: usize, now_ms: i64) {
        if let Some(cell) = self.written.get(slot) {
            cell.store(now_ms, Ordering::Relaxed);
        }
    }

    fn last_written(&self, slot: usize) -> i64 {
        self.written
            .get(slot)
            .map(|cell| cell.load(Ordering::Relaxed))
            .unwrap_or(i64::MIN / 2)
    }
}

struct ClusterInner {
    seeds: Vec<(String, u16)>,
    token: Option<String>,
    tls: Option<TlsConfig>,
    write_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    start: Instant,
    run_id: String,
    snapshot: RwLock<Arc<TopologySnapshot>>,
    failed: RwLock<HashMap<String, i64>>,
    peers: AsyncMutex<HashMap<String, Client>>,
    /// Closed when the refresh that is going on is done or given up.
    refreshing: StdMutex<Option<watch::Receiver<()>>>,
    slot_write_ids: RwLock<HashMap<usize, Arc<WriteIdTracker>>>,
    scatter_write_ids: Arc<WriteIdTracker>,
    rr_counter: AtomicU64,
    closed: AtomicBool,
}

impl ClusterInner {
    fn now_ms(&self) -> i64 {
        self.start.elapsed().as_millis() as i64
    }

    fn snapshot(&self) -> Arc<TopologySnapshot> {
        Arc::clone(&self.snapshot.read().unwrap())
    }

    fn avoid(&self, node_id: &str, now_ms: i64) -> bool {
        let failed = self.failed.read().unwrap();
        failed
            .get(node_id)
            .is_some_and(|&ts| now_ms.saturating_sub(ts) < AVOID_MS)
    }

    fn record_failure(&self, node_id: &str) {
        let now_ms = self.now_ms();
        self.failed
            .write()
            .unwrap()
            .insert(node_id.to_owned(), now_ms);
    }

    fn next_rand(&self) -> usize {
        let v = self.rr_counter.fetch_add(1, Ordering::Relaxed);
        // SplitMix64 mix for well-distributed replica selection.
        let mut z = v.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) as usize
    }

    fn write_ids_for(&self, slot: Option<usize>) -> Arc<WriteIdTracker> {
        let Some(slot) = slot else {
            return Arc::clone(&self.scatter_write_ids);
        };
        if let Some(existing) = self.slot_write_ids.read().unwrap().get(&slot) {
            return Arc::clone(existing);
        }
        let mut map = self.slot_write_ids.write().unwrap();
        Arc::clone(
            map.entry(slot).or_insert_with(|| {
                Arc::new(WriteIdTracker::new(format!("{}.{slot}", self.run_id)))
            }),
        )
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(TremulaError::Closed("cluster client closed".into()));
        }
        Ok(())
    }

    async fn get_peer(&self, node: &NodeInfo) -> Result<Client> {
        {
            let peers = self.peers.lock().await;
            self.ensure_open()?;
            if let Some(client) = peers.get(&node.id) {
                if !client.is_closed() {
                    return Ok(client.clone());
                }
            }
        }

        let mut cfg = ClientConfig::new(node.host.clone(), node.port);
        if let Some(token) = &self.token {
            cfg.token = Some(token.clone());
        }
        if let Some(timeout) = self.connect_timeout {
            cfg.connect_timeout = Some(timeout);
        }
        if let Some(tls) = &self.tls {
            let mut node_tls = tls.clone();
            if let Some(name) = &node.tls_name {
                node_tls.server_name = Some(name.clone());
            }
            cfg.tls = Some(node_tls);
        }

        let client = Client::connect_with_config(cfg).await?;

        let mut peers = self.peers.lock().await;
        // `close` takes what is in here once it has set this.
        if let Err(err) = self.ensure_open() {
            client.close();
            return Err(err);
        }
        if let Some(existing) = peers.get(&node.id) {
            if !existing.is_closed() {
                client.close();
                return Ok(existing.clone());
            }
        }
        peers.insert(node.id.clone(), client.clone());
        Ok(client)
    }

    async fn evict_peer(&self, node_id: &str) {
        let removed = self.peers.lock().await.remove(node_id);
        if let Some(c) = removed {
            c.close();
        }
    }

    async fn keep_only_peers(&self, valid_ids: &HashSet<String>) {
        let stale: Vec<Client> = {
            let mut peers = self.peers.lock().await;
            let stale_keys: Vec<String> = peers
                .keys()
                .filter(|k| !valid_ids.contains(*k))
                .cloned()
                .collect();
            stale_keys
                .into_iter()
                .filter_map(|k| peers.remove(&k))
                .collect()
        };
        for client in stale {
            client.close();
        }
    }

    async fn apply_topology(&self, topology: Map) -> Result<()> {
        let epoch = topology
            .get("epoch")
            .and_then(Value::as_i64)
            .ok_or_else(|| TremulaError::Protocol("cluster.topology missing epoch".into()))?;
        let slot_count = topology
            .get("slot_count")
            .and_then(Value::as_i64)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| TremulaError::Protocol("cluster.topology missing slot_count".into()))?;
        let default_depth = topology
            .get("default_depth")
            .and_then(Value::as_i64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(1);

        let mut rules = BTreeMap::new();
        if let Some(raw_rules) = topology.get("rules").and_then(Value::as_map) {
            for (prefix, depth_val) in raw_rules {
                if let Some(d) = depth_val.as_i64().and_then(|v| usize::try_from(v).ok()) {
                    rules.insert(prefix.clone(), d);
                }
            }
        }
        let router = ShardRouter::new(slot_count, default_depth, rules)?;

        let mut nodes = HashMap::new();
        if let Some(raw_nodes) = topology.get("nodes").and_then(Value::as_map) {
            for (id, node_val) in raw_nodes {
                let info = NodeInfo::from_value(id.clone(), node_val)?;
                if !info.suspended {
                    nodes.insert(id.clone(), info);
                }
            }
        }

        let mut slots = Vec::with_capacity(slot_count);
        if let Some(raw_slots) = topology.get("slots").and_then(Value::as_array) {
            for raw_slot in raw_slots {
                let map = raw_slot.as_map().ok_or_else(|| {
                    TremulaError::Protocol("topology slot entry must be a map".into())
                })?;
                let primary = map
                    .get("primary")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                let mut copies: Vec<String> = map
                    .get("in_sync")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                if let Some(ref p) = primary {
                    if !copies.iter().any(|c| c == p) {
                        copies.push(p.clone());
                    }
                }
                copies.retain(|id| nodes.contains_key(id));
                slots.push(SlotPlacement { primary, copies });
            }
        }

        if nodes.is_empty() {
            return Err(TremulaError::Protocol(
                "cluster.topology returned no active nodes".into(),
            ));
        }

        let valid_ids: HashSet<String> = nodes.keys().cloned().collect();
        let node_list: Vec<NodeInfo> = nodes.values().cloned().collect();

        {
            let mut snap_guard = self.snapshot.write().unwrap();
            if epoch < snap_guard.epoch {
                return Ok(());
            }
            let written = if snap_guard.written.len() == slots.len() {
                Arc::clone(&snap_guard.written)
            } else {
                Arc::new(
                    (0..slots.len())
                        .map(|_| AtomicI64::new(i64::MIN / 2))
                        .collect(),
                )
            };
            *snap_guard = Arc::new(TopologySnapshot {
                epoch,
                router,
                nodes,
                node_list,
                slots,
                written,
            });
        }

        {
            let mut failed = self.failed.write().unwrap();
            failed.retain(|id, _| valid_ids.contains(id));
        }
        self.keep_only_peers(&valid_ids).await;
        Ok(())
    }

    fn target_node(
        &self,
        snap: &TopologySnapshot,
        request: &Request,
        slot: Option<usize>,
        writes: bool,
    ) -> Result<NodeInfo> {
        let now_ms = self.now_ms();
        let mut primary_only = writes
            || request
                .opts
                .as_ref()
                .and_then(|o| o.get("consistency"))
                .and_then(Value::as_str)
                == Some("primary");

        if let Some(slot_idx) = slot {
            if let Some(placement) = snap.slots.get(slot_idx) {
                if now_ms.saturating_sub(snap.last_written(slot_idx)) < READ_YOUR_WRITES_MS {
                    primary_only = true;
                }
                let chosen_id = if primary_only {
                    placement.primary.as_deref()
                } else if !placement.copies.is_empty() {
                    let idx = self.next_rand() % placement.copies.len();
                    Some(placement.copies[idx].as_str())
                } else {
                    placement.primary.as_deref()
                };
                if let Some(id) = chosen_id {
                    if let Some(node) = snap.nodes.get(id) {
                        if !self.avoid(&node.id, now_ms) {
                            return Ok(node.clone());
                        }
                    }
                }
            }
        }

        if snap.node_list.is_empty() {
            return Err(TremulaError::Closed(
                "no cluster nodes available in topology".into(),
            ));
        }

        let good: Vec<&NodeInfo> = snap
            .node_list
            .iter()
            .filter(|n| !self.avoid(&n.id, now_ms))
            .collect();
        if !good.is_empty() {
            let idx = self.next_rand() % good.len();
            return Ok(good[idx].clone());
        }
        let idx = self.next_rand() % snap.node_list.len();
        Ok(snap.node_list[idx].clone())
    }
}

/// Topology-aware async cluster client for Tremula.
///
/// Automatically discovers cluster topology, routes requests using FNV-1a slot hashing,
/// enforces 1,500 ms read-your-writes stickiness per slot, attaches per-slot idempotent
/// `write_id` tokens to mutating operations, and retries transparently across failover.
#[derive(Clone)]
pub struct ClusterClient {
    inner: Arc<ClusterInner>,
}

impl std::fmt::Debug for ClusterClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterClient")
            .field("epoch", &self.epoch())
            .field("nodes", &self.nodes().len())
            .finish()
    }
}

impl ClusterClient {
    /// Connects to a Tremula cluster using the given seed addresses `(host, port)`.
    pub async fn connect(seeds: Vec<(String, u16)>) -> Result<Self> {
        Self::connect_with_config(ClusterConfig::new(seeds)).await
    }

    /// Connects to a Tremula cluster using [`ClusterConfig`].
    pub async fn connect_with_config(config: ClusterConfig) -> Result<Self> {
        if config.seeds.is_empty() {
            return Err(TremulaError::Protocol(
                "ClusterClient requires at least one seed address".into(),
            ));
        }
        let run_id = generate_session_id();
        let initial_router = ShardRouter::new(DEFAULT_SLOTS, 1, BTreeMap::new())?;
        let initial_snap = Arc::new(TopologySnapshot {
            epoch: 0,
            router: initial_router,
            nodes: HashMap::new(),
            node_list: Vec::new(),
            slots: Vec::new(),
            written: Arc::new(Vec::new()),
        });

        let inner = Arc::new(ClusterInner {
            seeds: config.seeds,
            token: config.token,
            tls: config.tls,
            write_timeout: config.write_timeout,
            connect_timeout: config.connect_timeout,
            start: Instant::now(),
            run_id: run_id.clone(),
            snapshot: RwLock::new(initial_snap),
            failed: RwLock::new(HashMap::new()),
            peers: AsyncMutex::new(HashMap::new()),
            refreshing: StdMutex::new(None),
            slot_write_ids: RwLock::new(HashMap::new()),
            scatter_write_ids: Arc::new(WriteIdTracker::new(format!("{run_id}.all"))),
            rr_counter: AtomicU64::new(1),
            closed: AtomicBool::new(false),
        });

        let client = Self { inner };
        client.refresh().await?;
        Ok(client)
    }

    /// This client on behalf of somebody who uses the application. See [`Client::with_identity`].
    pub fn with_identity(&self, identity: impl Into<Value>) -> Result<IdentifiedClusterClient> {
        let identity = Identity::new(identity.into())?;
        Ok(IdentifiedClusterClient::new(self.clone(), identity))
    }

    /// Returns the last observed cluster topology epoch.
    pub fn epoch(&self) -> i64 {
        self.inner.snapshot().epoch
    }

    /// Returns a snapshot of the active [`ShardRouter`].
    pub fn router(&self) -> ShardRouter {
        self.inner.snapshot().router.clone()
    }

    /// Returns the list of active cluster nodes from the latest topology snapshot.
    pub fn nodes(&self) -> Vec<NodeInfo> {
        self.inner.snapshot().node_list.clone()
    }

    /// Closes all pooled peer connections and stops retrying writes.
    pub async fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        let clients: Vec<Client> = {
            let mut peers = self.inner.peers.lock().await;
            peers.drain().map(|(_, c)| c).collect()
        };
        for c in clients {
            c.close();
        }
    }

    /// Actively refreshes cluster topology from known nodes and configured seeds using hedged requests.
    pub async fn refresh(&self) -> Result<()> {
        self.inner.ensure_open()?;
        let snap = self.inner.snapshot();
        let now_ms = self.inner.now_ms();
        let mut good = Vec::new();
        let mut bad = Vec::new();
        for node in &snap.node_list {
            if self.inner.avoid(&node.id, now_ms) {
                bad.push(node.clone());
            } else {
                good.push(node.clone());
            }
        }
        // Rotate lists slightly so we don't always hit the same node first.
        if !good.is_empty() {
            let rot = self.inner.next_rand() % good.len();
            good.rotate_left(rot);
        }
        if !bad.is_empty() {
            let rot = self.inner.next_rand() % bad.len();
            bad.rotate_left(rot);
        }

        let mut candidates = good;
        candidates.extend(bad);
        for (host, port) in &self.inner.seeds {
            candidates.push(NodeInfo {
                id: format!("seed:{host}:{port}"),
                name: format!("{host}:{port}"),
                host: host.clone(),
                port: *port,
                tls_name: None,
                leaving: false,
                suspended: false,
                version: String::new(),
                formats: (1, 1),
            });
        }

        let mut join_set: JoinSet<Result<Map>> = JoinSet::new();
        let mut idx = 0usize;
        let mut last_err: Option<TremulaError> = None;

        while idx < candidates.len() || !join_set.is_empty() {
            if idx < candidates.len() {
                let candidate = candidates[idx].clone();
                idx += 1;
                let inner = Arc::clone(&self.inner);
                join_set.spawn(async move { fetch_topology_from(&inner, candidate).await });
            }

            let wait = if idx < candidates.len() {
                Duration::from_millis(HEDGE_MS)
            } else {
                TOPOLOGY_TIMEOUT
            };

            match tokio::time::timeout(wait, join_set.join_next()).await {
                Ok(Some(Ok(Ok(topo)))) => {
                    join_set.abort_all();
                    self.inner.apply_topology(topo).await?;
                    return Ok(());
                }
                Ok(Some(Ok(Err(err)))) => {
                    last_err = Some(err);
                }
                Ok(Some(Err(join_err))) => {
                    last_err = Some(TremulaError::Protocol(format!(
                        "topology task failed: {join_err}"
                    )));
                }
                Ok(None) => break,
                Err(_) => {
                    // Hedge interval elapsed; launch next candidate or exit if all launched.
                    if idx >= candidates.len() {
                        break;
                    }
                }
            }
        }

        join_set.abort_all();
        Err(last_err.unwrap_or_else(|| {
            TremulaError::Closed("unable to reach any Tremula cluster node".into())
        }))
    }

    /// Like `refresh`, but everybody who needs it at the same time shares one.
    async fn refresh_together(&self) {
        let (mut done, mine) = {
            let mut refreshing = self.inner.refreshing.lock().unwrap();
            match refreshing.as_ref().filter(|r| r.has_changed().is_ok()) {
                Some(current) => (current.clone(), None),
                None => {
                    let (tx, rx) = watch::channel(());
                    *refreshing = Some(rx.clone());
                    (rx, Some(tx))
                }
            }
        };
        match mine {
            // Dropping this wakes the others, also if the caller gives up in the middle.
            Some(_tx) => {
                let _ = self.refresh().await;
            }
            None => {
                let _ = done.changed().await;
            }
        }
    }

    async fn try_elsewhere(&self, attempts: usize) {
        if attempts > 1 {
            let cap = 250u64.min(5u64 << attempts.min(6));
            let jitter = 1 + (self.inner.next_rand() as u64 % cap);
            tokio::time::sleep(Duration::from_millis(jitter)).await;
        }
        self.refresh_together().await;
    }

    async fn send_request_to(&self, node: &NodeInfo, request: &Request) -> Result<Value> {
        let peer = self.peer(node).await?;
        self.watch_over(node, peer.call_request(request)).await
    }

    /// Returns the outcome of each request.
    async fn send_group_to(
        &self,
        node: &NodeInfo,
        requests: &[Request],
    ) -> std::result::Result<Vec<Result<Value>>, GroupError> {
        let fail = |maybe_sent| move |error| GroupError { error, maybe_sent };
        let peer = self.peer(node).await.map_err(fail(false))?;
        let mut unsent = None;
        let group = async {
            let results = match peer.pipeline_each(requests).await {
                Ok(results) => results,
                Err(err) => {
                    unsent = Some(err);
                    return Err(TremulaError::Closed("not sent".into()));
                }
            };
            Ok(results)
        };
        let outcome = self.watch_over(node, group).await;
        if let Some(err) = unsent {
            return Err(fail(false)(err));
        }
        let results = outcome.map_err(fail(true))?;
        if results
            .iter()
            .any(|r| r.as_ref().is_err_and(TremulaError::is_lost))
        {
            self.inner.record_failure(&node.id);
            self.inner.evict_peer(&node.id).await;
        }
        Ok(results)
    }

    async fn peer(&self, node: &NodeInfo) -> Result<Client> {
        let peer = self.inner.get_peer(node).await;
        if peer.is_err() {
            self.inner.record_failure(&node.id);
        }
        peer
    }

    /// Waits for the reply of a node. If that takes long, this looks whether the node has been replaced,
    /// and fails if so. The request goes on in the meantime: it may still be on its way out.
    async fn watch_over<T>(
        &self,
        node: &NodeInfo,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::pin!(request);
        let mut backoff_ms = PATIENCE_MS;

        loop {
            let look = async {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                if !self.inner.closed.load(Ordering::Acquire) {
                    self.refresh_together().await;
                }
            };
            tokio::select! {
                biased;
                res = &mut request => {
                    if res.as_ref().is_err_and(TremulaError::is_lost) {
                        self.inner.record_failure(&node.id);
                        self.inner.evict_peer(&node.id).await;
                    }
                    return res;
                }
                _ = look => {
                    self.inner.ensure_open()?;
                    if !self.inner.snapshot().nodes.contains_key(&node.id) {
                        self.inner.record_failure(&node.id);
                        self.inner.evict_peer(&node.id).await;
                        return Err(TremulaError::Closed(format!(
                            "cluster node {} was replaced in topology",
                            node.id
                        )));
                    }
                    backoff_ms = (backoff_ms * 2).min(MAX_REFRESH_BACKOFF_MS);
                }
            }
        }
    }

    /// Executes a [`Request`] with automatic slot routing, read-your-writes stickiness,
    /// idempotent `write_id` assignment for writes, and failover retries.
    pub async fn call_request(&self, request: &Request) -> Result<Value> {
        if is_write_op(&request.op) {
            return self.execute_write(request).await;
        }

        let mut attempts = 0usize;
        loop {
            attempts += 1;
            let snap = self.inner.snapshot();
            let slot = slot_of(request, &snap.router);
            let node = self.inner.target_node(&snap, request, slot, false)?;
            let outcome = if is_repeatable(request) {
                self.send_request_to(&node, request).await
            } else {
                match self
                    .send_group_to(&node, std::slice::from_ref(request))
                    .await
                {
                    Ok(results) => {
                        return results.into_iter().collect::<Result<Vec<_>>>().map(first)
                    }
                    Err(failure) if failure.maybe_sent => return Err(failure.error),
                    Err(failure) => Err(failure.error),
                }
            };
            match outcome {
                Ok(val) => return Ok(val),
                Err(err) => {
                    if !err.is_transient()
                        || attempts >= READ_ATTEMPTS
                        || self.inner.closed.load(Ordering::Acquire)
                    {
                        return Err(err);
                    }
                }
            }
            self.try_elsewhere(attempts).await;
        }
    }

    async fn execute_write(&self, request: &Request) -> Result<Value> {
        let initial_snap = self.inner.snapshot();
        let initial_slot = slot_of(request, &initial_snap.router);

        let has_write_id = request
            .opts
            .as_ref()
            .is_some_and(|o| o.contains_key("write_id"));
        let (identified, guard) = if has_write_id {
            (request.clone(), None)
        } else {
            let tracker = self.inner.write_ids_for(initial_slot);
            let id = tracker.take();
            let attached = id.attach(request);
            (attached, Some(WriteIdGuard { tracker, id }))
        };

        let deadline = self.inner.write_timeout.map(|dur| Instant::now() + dur);
        let mut attempts = 0usize;

        let result = loop {
            attempts += 1;
            let cur = self.inner.snapshot();
            let cur_slot = slot_of(&identified, &cur.router);
            let node = match self.inner.target_node(&cur, &identified, cur_slot, true) {
                Ok(n) => n,
                Err(err) => break Err(err),
            };

            match self.send_request_to(&node, &identified).await {
                Ok(val) => {
                    if let Some(slot_idx) = cur_slot {
                        cur.mark_written(slot_idx, self.inner.now_ms());
                    }
                    break Ok(val);
                }
                Err(err) => {
                    let timed_out = deadline.is_some_and(|d| Instant::now() >= d);
                    if !err.is_transient() || self.inner.closed.load(Ordering::Acquire) || timed_out
                    {
                        break Err(err);
                    }
                }
            }
            self.try_elsewhere(attempts).await;
        };

        drop(guard);
        result
    }

    /// Executes a batch of requests across multiple slots in parallel, preserving per-slot
    /// ordering and returning all results in the original request order.
    pub async fn pipeline(&self, requests: &[Request]) -> Result<Vec<Value>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }

        let initial_snap = self.inner.snapshot();
        let mut guards = Vec::new();
        let mut identified = Vec::with_capacity(requests.len());

        for req in requests {
            let slot = slot_of(req, &initial_snap.router);
            let has_write_id = req
                .opts
                .as_ref()
                .is_some_and(|o| o.contains_key("write_id"));
            if is_write_op(&req.op) && !has_write_id {
                let tracker = self.inner.write_ids_for(slot);
                let id = tracker.take();
                identified.push(id.attach(req));
                guards.push(WriteIdGuard { tracker, id });
            } else {
                identified.push(req.clone());
            }
        }

        let mut results = vec![Value::Null; requests.len()];
        // Raised once the other requests are done.
        let mut plugin_err: Option<TremulaError> = None;
        let mut remaining: Vec<usize> = (0..requests.len()).collect();
        let deadline = self.inner.write_timeout.map(|dur| Instant::now() + dur);
        let mut attempts = 0usize;

        let outcome = loop {
            attempts += 1;
            let snap = self.inner.snapshot();
            let slots: Vec<Option<usize>> = identified
                .iter()
                .map(|req| slot_of(req, &snap.router))
                .collect();

            // Slots containing any write must route all requests for that slot to the primary.
            let mut written_slots: HashSet<Option<usize>> = HashSet::new();
            for &idx in &remaining {
                if is_write_op(&identified[idx].op) {
                    written_slots.insert(slots[idx]);
                }
            }

            let mut slot_targets: HashMap<Option<usize>, NodeInfo> = HashMap::new();
            let mut groups: HashMap<String, (NodeInfo, Vec<usize>)> = HashMap::new();
            let mut route_err: Option<TremulaError> = None;

            let mut plugin_target: Option<NodeInfo> = None;
            for &idx in &remaining {
                let slot = slots[idx];
                let is_pinned = is_about_plugins(&identified[idx]);
                let node = if let Some(node) = plugin_target.as_ref().filter(|_| is_pinned) {
                    node.clone()
                } else if written_slots.contains(&slot) && !is_pinned {
                    if let Some(existing) = slot_targets.get(&slot) {
                        existing.clone()
                    } else {
                        match self.inner.target_node(&snap, &identified[idx], slot, true) {
                            Ok(n) => {
                                slot_targets.insert(slot, n.clone());
                                n
                            }
                            Err(err) => {
                                route_err = Some(err);
                                break;
                            }
                        }
                    }
                } else {
                    match self.inner.target_node(&snap, &identified[idx], slot, false) {
                        Ok(n) => n,
                        Err(err) => {
                            route_err = Some(err);
                            break;
                        }
                    }
                };
                if is_pinned {
                    plugin_target.get_or_insert_with(|| node.clone());
                }
                groups
                    .entry(node.id.clone())
                    .or_insert_with(|| (node, Vec::new()))
                    .1
                    .push(idx);
            }

            if let Some(err) = route_err {
                break Err(err);
            }

            let mut join_set = JoinSet::new();
            let mut outcomes = Vec::with_capacity(groups.len());
            let single = groups.len() == 1;
            for (_, (node, group_indices)) in groups {
                let batch: Vec<Request> = group_indices
                    .iter()
                    .map(|&i| identified[i].clone())
                    .collect();
                if single {
                    let outcome = self.send_group_to(&node, &batch).await;
                    outcomes.push((group_indices, outcome));
                } else {
                    let cluster = self.clone();
                    join_set.spawn(async move {
                        (group_indices, cluster.send_group_to(&node, &batch).await)
                    });
                }
            }

            let mut failed_indices = Vec::new();
            let mut temporary_err: Option<TremulaError> = None;
            let mut fatal_err: Option<TremulaError> = None;
            while let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok(outcome) => outcomes.push(outcome),
                    Err(join_err) => {
                        fatal_err = Some(TremulaError::Protocol(format!(
                            "pipeline task failed: {join_err}"
                        )));
                    }
                }
            }
            for (group_indices, outcome) in outcomes {
                let group = match outcome {
                    Ok(group) => group,
                    Err(GroupError { error, maybe_sent }) => {
                        let stuck = maybe_sent
                            && group_indices
                                .iter()
                                .any(|&i| changes_plugins(&identified[i]));
                        if error.is_transient() && !stuck {
                            temporary_err = Some(error);
                            failed_indices.extend(group_indices);
                        } else {
                            fatal_err = Some(error);
                        }
                        continue;
                    }
                };
                // Each error is judged by itself. If one is temporary, the whole group is repeated, because that keeps
                // the order, except for changes of plugins: whatever their answer is, it stays.
                let mut repeat = false;
                for (&index, result) in group_indices.iter().zip(group) {
                    match result {
                        Ok(value) => results[index] = value,
                        Err(err) if changes_plugins(&identified[index]) => {
                            plugin_err.get_or_insert(err);
                        }
                        Err(err) if err.is_transient() => {
                            repeat = true;
                            temporary_err = Some(err);
                        }
                        Err(err) => {
                            fatal_err.get_or_insert(err);
                        }
                    }
                }
                if repeat {
                    let again = |i: &usize| !changes_plugins(&identified[*i]);
                    failed_indices.extend(group_indices.into_iter().filter(again));
                }
            }

            let now_ms = self.inner.now_ms();
            for &idx in &remaining {
                if is_write_op(&identified[idx].op) {
                    if let Some(slot_idx) = slots[idx] {
                        snap.mark_written(slot_idx, now_ms);
                    }
                }
            }

            if let Some(err) = fatal_err {
                break Err(err);
            }

            if failed_indices.is_empty() {
                break Ok(());
            }

            failed_indices.sort_unstable();
            remaining = failed_indices;

            let timed_out = deadline.is_some_and(|d| Instant::now() >= d);
            if self.inner.closed.load(Ordering::Acquire) || timed_out {
                break Err(temporary_err.unwrap_or(TremulaError::Timeout));
            }
            self.try_elsewhere(attempts).await;
        };

        drop(guards);
        match plugin_err {
            Some(err) => Err(err),
            None => outcome.map(|()| results),
        }
    }

    /// Asks a node about itself.
    pub async fn hello(&self) -> Result<Map> {
        self.send(Request::new("hello")).await?.into_map()
    }

    pub(crate) async fn send(&self, request: Request) -> Result<Value> {
        self.call_request(&request).await
    }
}

struct WriteIdGuard {
    tracker: Arc<WriteIdTracker>,
    id: WriteId,
}

impl Drop for WriteIdGuard {
    fn drop(&mut self) {
        self.tracker.answered(&self.id);
    }
}

async fn fetch_topology_from(inner: &ClusterInner, node: NodeInfo) -> Result<Map> {
    let is_seed = node.id.starts_with("seed:");
    let client = if is_seed {
        inner.ensure_open()?;
        let mut cfg = ClientConfig::new(node.host.clone(), node.port);
        cfg.token = inner.token.clone();
        cfg.tls = inner.tls.clone();
        cfg.connect_timeout = Some(TOPOLOGY_TIMEOUT);
        cfg.request_timeout = Some(TOPOLOGY_TIMEOUT);
        Client::connect_with_config(cfg).await?
    } else {
        inner.get_peer(&node).await?
    };

    let req = Request::new("cluster.topology");
    let res = client
        .call_request_with_flags(&req, false, Some(TOPOLOGY_TIMEOUT))
        .await;
    if is_seed {
        client.close();
    }
    res?.into_map()
}

fn slot_of(request: &Request, router: &ShardRouter) -> Option<usize> {
    if request.op != "batch" {
        if let Some(p) = request.text_path() {
            return router.route(p).slot;
        }
    }
    // Check explicit path, opts["sources"], batch guards, and nested batch ops.
    if let Some(p) = request.text_path() {
        return router.route(p).slot;
    }
    if let Some(opts) = &request.opts {
        if let Some(sources) = opts.get("sources").and_then(Value::as_array) {
            for src in sources {
                if let Some(p) = src.as_str() {
                    return router.route(p).slot;
                }
            }
        }
        if request.op == "batch" {
            if let Some(guards) = opts.get("guards").and_then(Value::as_array) {
                for guard in guards {
                    if let Some(p) = guard
                        .as_map()
                        .and_then(|m| m.get("path"))
                        .and_then(Value::as_str)
                    {
                        return router.route(p).slot;
                    }
                }
            }
        }
    }
    if request.op == "batch" {
        if let Some(ops) = request.value.as_ref().and_then(Value::as_array) {
            for op in ops {
                if let Some(arr) = op.as_array() {
                    if let Some(p) = arr.get(1).and_then(Value::as_str) {
                        return router.route(p).slot;
                    }
                    if let Some(sources) = arr
                        .get(3)
                        .and_then(Value::as_map)
                        .and_then(|m| m.get("sources"))
                        .and_then(Value::as_array)
                    {
                        for src in sources {
                            if let Some(p) = src.as_str() {
                                return router.route(p).slot;
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

fn generate_session_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = u64::from(std::process::id());
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut x = nanos ^ pid.rotate_left(21) ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    format!("{x:016x}")
}
