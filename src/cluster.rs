use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinSet;

use crate::client::{
    consistency_opts, BatchGuard, Client, ClientConfig, ExpireOptions, MergeOptions, SetOptions,
    StreamAddOptions, TlsConfig, TsAddOptions,
};
use crate::error::{Result, TremulaError};
use crate::frame::{Request, RequestPath};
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
    )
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
    refresh_state: AsyncMutex<Option<Arc<Notify>>>,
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

    async fn get_peer(&self, node: &NodeInfo) -> Result<Client> {
        {
            let peers = self.peers.lock().await;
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
            refresh_state: AsyncMutex::new(None),
            slot_write_ids: RwLock::new(HashMap::new()),
            scatter_write_ids: Arc::new(WriteIdTracker::new(format!("{run_id}.all"))),
            rr_counter: AtomicU64::new(1),
            closed: AtomicBool::new(false),
        });

        let client = Self { inner };
        client.refresh().await?;
        Ok(client)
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

    async fn refresh_together(&self) {
        let (notify, is_leader) = {
            let mut guard = self.inner.refresh_state.lock().await;
            if let Some(existing) = guard.as_ref() {
                (Arc::clone(existing), false)
            } else {
                let n = Arc::new(Notify::new());
                *guard = Some(Arc::clone(&n));
                (n, true)
            }
        };

        if !is_leader {
            notify.notified().await;
            return;
        }

        let _ = self.refresh().await;
        {
            let mut guard = self.inner.refresh_state.lock().await;
            *guard = None;
        }
        notify.notify_waiters();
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
        let peer = match self.inner.get_peer(node).await {
            Ok(p) => p,
            Err(err) => {
                self.inner.record_failure(&node.id);
                return Err(err);
            }
        };

        let fut = peer.call_request(request);
        tokio::pin!(fut);
        let mut backoff_ms = PATIENCE_MS;

        loop {
            tokio::select! {
                res = &mut fut => {
                    if let Err(ref err) = res {
                        if matches!(err, TremulaError::Io(_) | TremulaError::Closed(_) | TremulaError::Timeout) {
                            self.inner.record_failure(&node.id);
                            self.inner.evict_peer(&node.id).await;
                        }
                    }
                    return res;
                }
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {
                    if self.inner.closed.load(Ordering::Acquire) {
                        return Err(TremulaError::Closed("cluster client closed".into()));
                    }
                    self.refresh_together().await;
                    let still_present = self.inner.snapshot().nodes.contains_key(&node.id);
                    if !still_present {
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

    async fn send_pipeline_to(&self, node: &NodeInfo, requests: &[Request]) -> Result<Vec<Value>> {
        let peer = match self.inner.get_peer(node).await {
            Ok(p) => p,
            Err(err) => {
                self.inner.record_failure(&node.id);
                return Err(err);
            }
        };

        let fut = peer.pipeline(requests);
        tokio::pin!(fut);
        let mut backoff_ms = PATIENCE_MS;

        loop {
            tokio::select! {
                res = &mut fut => {
                    if let Err(ref err) = res {
                        if matches!(err, TremulaError::Io(_) | TremulaError::Closed(_) | TremulaError::Timeout) {
                            self.inner.record_failure(&node.id);
                            self.inner.evict_peer(&node.id).await;
                        }
                    }
                    return res;
                }
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {
                    if self.inner.closed.load(Ordering::Acquire) {
                        return Err(TremulaError::Closed("cluster client closed".into()));
                    }
                    self.refresh_together().await;
                    let still_present = self.inner.snapshot().nodes.contains_key(&node.id);
                    if !still_present {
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

    /// Executes a command routed to the appropriate cluster node.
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
            match self.send_request_to(&node, request).await {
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

            for &idx in &remaining {
                let slot = slots[idx];
                let node = if written_slots.contains(&slot) {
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
                groups
                    .entry(node.id.clone())
                    .or_insert_with(|| (node, Vec::new()))
                    .1
                    .push(idx);
            }

            if let Some(err) = route_err {
                break Err(err);
            }

            let mut failed_indices = Vec::new();
            let mut temporary_err: Option<TremulaError> = None;
            let mut fatal_err: Option<TremulaError> = None;

            if groups.len() == 1 {
                let (_, (node, group_indices)) = groups.into_iter().next().unwrap();
                let batch: Vec<Request> = group_indices
                    .iter()
                    .map(|&i| identified[i].clone())
                    .collect();
                match self.send_pipeline_to(&node, &batch).await {
                    Ok(vals) => {
                        for (&orig_idx, val) in group_indices.iter().zip(vals) {
                            results[orig_idx] = val;
                        }
                    }
                    Err(err) if err.is_transient() => {
                        temporary_err = Some(err);
                        failed_indices.extend(group_indices);
                    }
                    Err(err) => {
                        fatal_err = Some(err);
                    }
                }
            } else {
                let mut join_set = JoinSet::new();
                for (_, (node, group_indices)) in groups {
                    let batch: Vec<Request> = group_indices
                        .iter()
                        .map(|&i| identified[i].clone())
                        .collect();
                    let cluster = self.clone();
                    join_set.spawn(async move {
                        let res = cluster.send_pipeline_to(&node, &batch).await;
                        (group_indices, res)
                    });
                }
                while let Some(joined) = join_set.join_next().await {
                    match joined {
                        Ok((group_indices, Ok(vals))) => {
                            for (&orig_idx, val) in group_indices.iter().zip(vals) {
                                results[orig_idx] = val;
                            }
                        }
                        Ok((group_indices, Err(err))) if err.is_transient() => {
                            temporary_err = Some(err);
                            failed_indices.extend(group_indices);
                        }
                        Ok((_, Err(err))) => {
                            fatal_err = Some(err);
                        }
                        Err(join_err) => {
                            fatal_err = Some(TremulaError::Protocol(format!(
                                "pipeline task failed: {join_err}"
                            )));
                        }
                    }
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
        outcome?;
        Ok(results)
    }

    // --- Connection & Server Admin ---

    pub async fn ping(&self, msg: Option<&str>) -> Result<Value> {
        self.call("ping", None, msg.map(Value::from), None).await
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
        self.del_with_consistency(path, None).await
    }

    pub async fn del_with_consistency(&self, path: &str, consistency: Option<&str>) -> Result<i64> {
        self.call("del", Some(path), None, consistency_opts(consistency))
            .await?
            .into_i64()
    }

    pub async fn exists(&self, path: &str) -> Result<bool> {
        self.exists_with_consistency(path, None).await
    }

    pub async fn exists_with_consistency(
        &self,
        path: &str,
        consistency: Option<&str>,
    ) -> Result<bool> {
        self.call("exists", Some(path), None, consistency_opts(consistency))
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
        self.incr_with_consistency(path, delta, None).await
    }

    pub async fn incr_with_consistency(
        &self,
        path: &str,
        delta: i64,
        consistency: Option<&str>,
    ) -> Result<i64> {
        let value = if delta == 1 {
            None
        } else {
            Some(Value::Int(delta))
        };
        self.call("incr", Some(path), value, consistency_opts(consistency))
            .await?
            .into_i64()
    }

    pub async fn decr(&self, path: &str, delta: i64) -> Result<i64> {
        self.decr_with_consistency(path, delta, None).await
    }

    pub async fn decr_with_consistency(
        &self,
        path: &str,
        delta: i64,
        consistency: Option<&str>,
    ) -> Result<i64> {
        let value = if delta == 1 {
            None
        } else {
            Some(Value::Int(delta))
        };
        self.call("decr", Some(path), value, consistency_opts(consistency))
            .await?
            .into_i64()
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
