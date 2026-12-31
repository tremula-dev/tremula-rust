use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tremula::{
    tremula_map, BatchGuard, Client, ClientConfig, ClusterClient, ClusterConfig, ExpireOptions,
    Request, SetOptions, StreamAddOptions, TremulaError, TsAddOptions, Value,
};

const DEFAULT_TREMULA_BIN: &str = "/Users/stephenbelanger/Code/crystal/tremula/tremula/bin/tremula";

fn tremula_bin() -> Option<PathBuf> {
    let path = std::env::var("TREMULA_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(DEFAULT_TREMULA_BIN));
    if path.is_file() {
        Some(path)
    } else {
        eprintln!(
            "skipping live integration test: tremula binary not found at {}",
            path.display()
        );
        None
    }
}

fn allocate_ports(count: usize) -> Vec<u16> {
    let listeners: Vec<TcpListener> = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect()
}

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn spawn(bin: &Path, args: &[String]) -> Self {
        let child = Command::new(bin)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {}: {e}", bin.display()));
        Self { child }
    }

    fn kill_now(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{ts}-{seq}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn wait_for_server(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(client) = Client::connect("127.0.0.1", port).await {
            if client.ping(None).await.is_ok() {
                client.close();
                return;
            }
            client.close();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for tremula server on port {port}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_cluster(ports: &[u16], expected_nodes: usize) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(client) = Client::connect("127.0.0.1", ports[0]).await {
            if let Ok(topo) = client.cluster_topology().await {
                let active_nodes = topo
                    .get("nodes")
                    .and_then(Value::as_map)
                    .map(|m| {
                        m.values()
                            .filter(|v| {
                                !v.as_map()
                                    .and_then(|nm| nm.get("suspended"))
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false)
                            })
                            .count()
                    })
                    .unwrap_or(0);
                let all_slots_ready = topo
                    .get("slots")
                    .and_then(Value::as_array)
                    .map(|slots| {
                        !slots.is_empty()
                            && slots.iter().all(|s| {
                                let primary_ok = s
                                    .as_map()
                                    .and_then(|m| m.get("primary"))
                                    .and_then(Value::as_str)
                                    .is_some();
                                let replicas_ok = s
                                    .as_map()
                                    .and_then(|m| m.get("in_sync"))
                                    .and_then(Value::as_array)
                                    .map(|arr| !arr.is_empty())
                                    .unwrap_or(false);
                                primary_ok && replicas_ok
                            })
                    })
                    .unwrap_or(false);
                if active_nodes == expected_nodes && all_slots_ready {
                    client.close();
                    return;
                }
            }
            client.close();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {expected_nodes}-node cluster to converge"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_full_feature_suite() {
    let Some(bin) = tremula_bin() else {
        return;
    };
    let port = allocate_ports(1)[0];
    let _server = ChildGuard::spawn(
        &bin,
        &[
            "--host=127.0.0.1".into(),
            format!("--port={port}"),
            "--allow-unauthenticated".into(),
            "--workers=4".into(),
        ],
    );
    wait_for_server(port).await;

    let client = Client::connect("127.0.0.1", port).await.unwrap();

    // Connection & Admin
    assert_eq!(client.ping(None).await.unwrap(), Value::from("pong"));
    assert_eq!(
        client.ping(Some("hello")).await.unwrap(),
        Value::from("hello")
    );
    let hello = client.hello(None).await.unwrap();
    assert_eq!(hello.get("server").and_then(Value::as_str), Some("tremula"));
    assert_eq!(hello.get("wire_version").and_then(Value::as_i64), Some(1));
    assert_eq!(hello.get("encoding").and_then(Value::as_str), Some("cbor"));
    assert!(!client.info().await.unwrap().is_empty());
    assert!(!client.metrics().await.unwrap().is_empty());

    // Tree CRUD, get_meta, merge, exists, type, children, conditional set
    assert!(client.set("users.alice.name", "Alice").await.unwrap());
    assert_eq!(
        client.get("users.alice.name").await.unwrap(),
        Value::from("Alice")
    );
    assert!(client.exists("users.alice.name").await.unwrap());
    assert_eq!(
        client.node_type("users.alice.name").await.unwrap(),
        "string"
    );
    assert_eq!(client.node_type("users.alice").await.unwrap(), "map");

    let meta = client.get_meta("users.alice.name").await.unwrap().unwrap();
    let version = meta.get("version").and_then(Value::as_i64).unwrap();
    assert_eq!(meta.get("value").and_then(Value::as_str), Some("Alice"));
    assert!(!client
        .set_with_options("users.alice.name", "Bob", SetOptions::new().nx())
        .await
        .unwrap());
    assert!(client
        .set_with_options(
            "users.alice.name",
            "Alice2",
            SetOptions::new().if_version(version)
        )
        .await
        .unwrap());
    assert!(!client
        .set_with_options(
            "users.alice.name",
            "Stale",
            SetOptions::new().if_version(version)
        )
        .await
        .unwrap());

    assert!(client
        .merge(
            "users.alice",
            tremula_map! { "role" => "admin", "active" => true }
        )
        .await
        .unwrap());
    assert_eq!(
        client.get("users.alice.role").await.unwrap(),
        Value::from("admin")
    );
    let mut kids = client.children(Some("users.alice")).await.unwrap();
    kids.sort();
    assert_eq!(kids, vec!["active", "name", "role"]);
    assert!(client.memory_usage("users").await.unwrap().unwrap() > 0);
    assert!(!client.memory_stats().await.unwrap().is_empty());
    assert!(!client.memory_top(5).await.unwrap().is_empty());
    assert!(client.dbsize().await.unwrap() >= 1);

    // Filter query: cart[?(@.qty > 1)].sku
    let cart = Value::Array(vec![
        Value::Map(tremula_map! { "sku" => "A1", "qty" => 1 }),
        Value::Map(tremula_map! { "sku" => "B2", "qty" => 3 }),
        Value::Map(tremula_map! { "sku" => "C3", "qty" => 5 }),
    ]);
    assert!(client.set("cart", cart).await.unwrap());
    let skus = client.get("cart[?(@.qty > 1)].sku").await.unwrap();
    assert_eq!(
        skus,
        Value::Array(vec![Value::from("B2"), Value::from("C3")])
    );

    // Counters & toggle
    assert_eq!(client.incr("counters.hits", 1).await.unwrap(), 1);
    assert_eq!(client.incr("counters.hits", 4).await.unwrap(), 5);
    assert_eq!(client.decr("counters.hits", 2).await.unwrap(), 3);
    let score = client.incr_float("counters.ratio", 1.5).await.unwrap();
    assert!((score - 1.5).abs() < 1e-9);
    assert!(client.toggle("counters.flag").await.unwrap());
    assert!(!client.toggle("counters.flag").await.unwrap());

    // TTL: expire, pttl, ttl, touch, persist
    assert!(client.set("ephemeral.k", "v").await.unwrap());
    assert!(client
        .expire("ephemeral.k", ExpireOptions::ttl_ms(60_000))
        .await
        .unwrap());
    let pttl = client.pttl("ephemeral.k").await.unwrap();
    assert!(pttl > 0 && pttl <= 60_000);
    let ttl = client.ttl("ephemeral.k").await.unwrap();
    assert!(ttl > 0 && ttl <= 60);
    assert!(client.touch("ephemeral.k").await.unwrap());
    assert!(client.persist("ephemeral.k").await.unwrap());
    assert_eq!(client.pttl("ephemeral.k").await.unwrap(), -1);

    // Atomic batch with passing and failing guards
    assert!(client.set("acct.balance", 100).await.unwrap());
    let batch_ok = client
        .batch(
            &[
                Request::new("decr")
                    .with_path("acct.balance")
                    .with_value(25),
                Request::new("incr").with_path("acct.spent").with_value(25),
            ],
            &[BatchGuard::gte("acct.balance", 25)],
            Some("acct"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        batch_ok.get("committed").and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(client.get("acct.balance").await.unwrap(), Value::Int(75));

    let batch_fail = client
        .batch(
            &[Request::new("decr")
                .with_path("acct.balance")
                .with_value(1000)],
            &[BatchGuard::gte("acct.balance", 1000)],
            Some("acct"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        batch_fail.get("committed").and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        batch_fail.get("failed_guard").and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(client.get("acct.balance").await.unwrap(), Value::Int(75));

    // Leases
    let acq = client
        .lease_acquire("locks.job1", 5_000, "worker-a")
        .await
        .unwrap();
    assert_eq!(acq.get("acquired").and_then(Value::as_bool), Some(true));
    let fence = acq.get("fence").and_then(Value::as_i64).unwrap();
    let contend = client
        .lease_acquire("locks.job1", 5_000, "worker-b")
        .await
        .unwrap();
    assert_eq!(
        contend.get("acquired").and_then(Value::as_bool),
        Some(false)
    );
    let renewed = client
        .lease_renew("locks.job1", fence, 10_000)
        .await
        .unwrap();
    assert_eq!(renewed.get("renewed").and_then(Value::as_bool), Some(true));
    let fence2 = renewed.get("fence").and_then(Value::as_i64).unwrap();
    assert!(fence2 > fence);
    assert!(client.lease_release("locks.job1", fence2).await.unwrap());

    // Lists
    assert_eq!(
        client
            .list_push("lists.q", vec![Value::from("b"), Value::from("c")], false)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        client
            .list_push("lists.q", vec![Value::from("a")], true)
            .await
            .unwrap(),
        3
    );
    assert_eq!(client.list_len("lists.q").await.unwrap(), 3);
    assert_eq!(
        client.list_range("lists.q", 0, -1).await.unwrap(),
        vec![Value::from("a"), Value::from("b"), Value::from("c")]
    );
    assert_eq!(
        client.list_pop("lists.q", true).await.unwrap(),
        Value::from("a")
    );
    assert_eq!(
        client.list_pop("lists.q", false).await.unwrap(),
        Value::from("c")
    );

    // Sets (CBOR Tag 258)
    assert_eq!(
        client
            .set_add("sets.tags", vec![Value::from("rust"), Value::from("cbor")])
            .await
            .unwrap(),
        2
    );
    let raw_set = client
        .call("set.members", Some("sets.tags"), None, None)
        .await
        .unwrap();
    assert!(matches!(raw_set, Value::Set(_)));
    let members = client.set_members("sets.tags").await.unwrap();
    assert_eq!(members.len(), 2);
    assert!(client.set_is_member("sets.tags", "rust").await.unwrap());
    assert_eq!(client.set_card("sets.tags").await.unwrap(), 2);
    assert_eq!(
        client
            .set_rem("sets.tags", vec![Value::from("cbor")])
            .await
            .unwrap(),
        1
    );

    // Sorted Sets
    assert_eq!(
        client
            .zset_add(
                "zsets.lb",
                vec![
                    (Value::from("alice"), 10.0),
                    (Value::from("bob"), 25.0),
                    (Value::from("carol"), 15.0),
                ],
            )
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        client.zset_score("zsets.lb", "bob").await.unwrap(),
        Some(25.0)
    );
    assert_eq!(
        client.zset_rank("zsets.lb", "bob", true).await.unwrap(),
        Some(0)
    );
    assert_eq!(client.zset_card("zsets.lb").await.unwrap(), 3);
    assert_eq!(
        client
            .zset_range("zsets.lb", 0, -1, true)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        client
            .zset_range_by_score("zsets.lb", Some(10.0), Some(20.0), None, false)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        client.zset_incr("zsets.lb", "alice", 20.0).await.unwrap(),
        30.0
    );
    assert_eq!(
        client
            .zset_pop_min("zsets.lb", Some(1))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .zset_pop_max("zsets.lb", Some(1))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .zset_rem("zsets.lb", vec![Value::from("bob")])
            .await
            .unwrap(),
        1
    );

    // Streams + Consumer Groups
    let id1 = client
        .stream_add(
            "streams.events",
            Some(Value::Map(tremula_map! { "k" => "v1" })),
            StreamAddOptions::new(),
        )
        .await
        .unwrap();
    let _id2 = client
        .stream_add(
            "streams.events",
            Some(Value::Map(tremula_map! { "k" => "v2" })),
            StreamAddOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(client.stream_len("streams.events").await.unwrap(), 2);
    assert_eq!(
        client
            .stream_range("streams.events", "-", "+", None)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(client
        .stream_group_create("streams.events", "g1", "0-0", true)
        .await
        .unwrap());
    let entries = client
        .stream_group_read("streams.events", "g1", "c1", 10)
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    let pending = client
        .stream_group_pending("streams.events", "g1", Some("c1"))
        .await
        .unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(
        client
            .stream_group_ack("streams.events", "g1", &[id1.as_str()])
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        client
            .stream_trim("streams.events", Some(1), None)
            .await
            .unwrap(),
        1
    );

    // Bloom, HLL, Time Series, Bitmaps
    assert_eq!(
        client
            .bloom_add(
                "prob.bloom",
                vec![Value::from("alpha"), Value::from("beta")],
                Some(1000),
                Some(0.01),
            )
            .await
            .unwrap(),
        2
    );
    assert!(client.bloom_exists("prob.bloom", "alpha").await.unwrap());
    assert!(client.bloom_info("prob.bloom").await.unwrap().is_some());

    assert!(client
        .hll_add("prob.hll1", vec![Value::from("u1"), Value::from("u2")])
        .await
        .unwrap());
    assert!(client
        .hll_add("prob.hll2", vec![Value::from("u2"), Value::from("u3")])
        .await
        .unwrap());
    assert!(client.hll_count("prob.hll1").await.unwrap() >= 2);
    assert!(
        client
            .hll_merge("prob.hll_merged", &["prob.hll1", "prob.hll2"])
            .await
            .unwrap()
            >= 3
    );

    client
        .ts_add("metrics.cpu", 10.0, TsAddOptions::new().timestamp_ms(1_000))
        .await
        .unwrap();
    client
        .ts_add("metrics.cpu", 20.0, TsAddOptions::new().timestamp_ms(1_500))
        .await
        .unwrap();
    client
        .ts_add("metrics.cpu", 30.0, TsAddOptions::new().timestamp_ms(2_000))
        .await
        .unwrap();
    assert_eq!(client.ts_len("metrics.cpu").await.unwrap(), 3);
    assert_eq!(
        client
            .ts_range("metrics.cpu", None, None)
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(client.ts_latest("metrics.cpu").await.unwrap().is_some());
    let agg = client
        .ts_aggregate("metrics.cpu", "avg", 1_000, None, None)
        .await
        .unwrap();
    assert_eq!(agg.len(), 2);

    assert_eq!(client.bit_set("bits.a", 0, 1).await.unwrap(), 0);
    assert_eq!(client.bit_set("bits.a", 7, 1).await.unwrap(), 0);
    assert_eq!(client.bit_get("bits.a", 0).await.unwrap(), 1);
    assert_eq!(client.bit_count("bits.a", None, None).await.unwrap(), 2);
    assert_eq!(client.bit_set("bits.b", 0, 1).await.unwrap(), 0);
    assert_eq!(
        client
            .bit_op("bits.and", "and", &["bits.a", "bits.b"])
            .await
            .unwrap(),
        1
    );
    assert_eq!(client.bit_count("bits.and", None, None).await.unwrap(), 1);

    // Secondary Indexes
    client
        .set(
            "docs.d1",
            tremula_map! { "status" => "open", "title" => "One" },
        )
        .await
        .unwrap();
    client
        .set(
            "docs.d2",
            tremula_map! { "status" => "closed", "title" => "Two" },
        )
        .await
        .unwrap();
    client
        .index_create("idx_status", "docs", "status")
        .await
        .unwrap();
    assert!(!client.index_list().await.unwrap().is_empty());
    let matched = client
        .index_query("idx_status", "open", false)
        .await
        .unwrap();
    assert_eq!(matched, Value::Array(vec![Value::from("docs.d1")]));
    let matched_vals = client
        .index_query("idx_status", "open", true)
        .await
        .unwrap();
    assert!(matched_vals.as_map().unwrap().contains_key("docs.d1"));
    assert!(client.index_drop("idx_status").await.unwrap());

    // Prepared path handle ("PH") + call_plan
    let handle = client.prepare_path("users.alice.name").await.unwrap();
    assert_eq!(handle.len(), 6);
    assert_eq!(&handle[0..2], b"PH");
    let via_plan = client
        .call_plan("get", &handle, None, None, None)
        .await
        .unwrap();
    assert_eq!(via_plan, Value::from("Alice2"));

    // Pipeline
    let piped = client
        .pipeline(&[
            Request::new("set").with_path("pipe.a").with_value(10),
            Request::new("incr").with_path("pipe.a").with_value(5),
            Request::new("get").with_path("pipe.a"),
        ])
        .await
        .unwrap();
    assert_eq!(
        piped,
        vec![Value::Bool(true), Value::Int(15), Value::Int(15)]
    );

    // NO_REPLY fire-and-forget
    client
        .send_no_reply("incr", Some("noreply.c"), None, None)
        .await
        .unwrap();
    client
        .send_no_reply("incr", Some("noreply.c"), None, None)
        .await
        .unwrap();
    assert_eq!(client.get("noreply.c").await.unwrap(), Value::Int(2));

    // Subscriptions: watch, stream_follow, live_query, unsubscribe
    let mut watch_sub = client.watch("watched").await.unwrap();
    client.set("watched.x", 123).await.unwrap();
    let ev = watch_sub
        .recv_timeout(Duration::from_secs(2))
        .await
        .expect("watch event");
    let ev_map = ev.as_map().unwrap();
    assert_eq!(ev_map.get("kind").and_then(Value::as_str), Some("watch"));
    assert_eq!(ev_map.get("event").and_then(Value::as_str), Some("change"));
    assert_eq!(
        ev_map.get("path").and_then(Value::as_str),
        Some("watched.x")
    );
    assert!(client.unsubscribe(&mut watch_sub).await.unwrap());
    assert!(!client.unsubscribe(&mut watch_sub).await.unwrap());

    let mut follow_sub = client.stream_follow("streams.live", "$").await.unwrap();
    let live_id = client
        .stream_add(
            "streams.live",
            Some(Value::from("hello")),
            StreamAddOptions::new(),
        )
        .await
        .unwrap();
    let sev = follow_sub
        .recv_timeout(Duration::from_secs(2))
        .await
        .expect("stream event");
    let sev_map = sev.as_map().unwrap();
    assert_eq!(sev_map.get("kind").and_then(Value::as_str), Some("stream"));
    assert_eq!(
        sev_map.get("id").and_then(Value::as_str),
        Some(live_id.as_str())
    );
    assert!(client.unsubscribe(&mut follow_sub).await.unwrap());

    client.set("lq.a", 1).await.unwrap();
    let mut lq_sub = client.live_query("lq.a").await.unwrap();
    let init_ev = lq_sub
        .recv_timeout(Duration::from_secs(2))
        .await
        .expect("live_query initial");
    assert_eq!(
        init_ev
            .as_map()
            .unwrap()
            .get("event")
            .and_then(Value::as_str),
        Some("initial")
    );
    client.set("lq.a", 2).await.unwrap();
    let upd_ev = lq_sub
        .recv_timeout(Duration::from_secs(2))
        .await
        .expect("live_query update");
    assert_eq!(
        upd_ev
            .as_map()
            .unwrap()
            .get("event")
            .and_then(Value::as_str),
        Some("update")
    );
    assert_eq!(upd_ev.as_map().unwrap().get("value"), Some(&Value::Int(2)));
    assert!(client.unsubscribe(&mut lq_sub).await.unwrap());

    // Error handling: WRONGTYPE & INVALIDPATH
    client.set("err.str", "not-a-list").await.unwrap();
    let wrong_type = client
        .list_push("err.str", vec![Value::from(1)], false)
        .await;
    assert!(matches!(wrong_type, Err(TremulaError::WrongType(_))));

    let bad_path = client.set("bad..path", 1).await;
    assert!(matches!(bad_path, Err(TremulaError::InvalidPath(_))));

    // Shard admin helpers & delete
    assert!(client.shard_set_depth("custom_ns", 2).await.unwrap());
    assert_eq!(
        client.shard_rules().await.unwrap().get("custom_ns"),
        Some(&Value::Int(2))
    );
    assert!(client
        .shard_route("custom_ns.a.b")
        .await
        .unwrap()
        .contains_key("slot"));
    assert!(client.shard_del_depth("custom_ns").await.unwrap());
    assert!(!client.shard_stats().await.unwrap().is_empty());
    assert_eq!(client.del("users.alice.name").await.unwrap(), 1);

    client.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_acl_auth() {
    let Some(bin) = tremula_bin() else {
        return;
    };
    let port = allocate_ports(1)[0];
    let _server = ChildGuard::spawn(
        &bin,
        &[
            "--host=127.0.0.1".into(),
            format!("--port={port}"),
            "--acl=secret:admin:*=rwsa".into(),
            "--workers=2".into(),
        ],
    );
    wait_for_server(port).await;

    // Unauthenticated client gets NOAUTH on data commands.
    let unauth = Client::connect("127.0.0.1", port).await.unwrap();
    let err = unauth.get("a").await.unwrap_err();
    assert_eq!(err.code(), Some("NOAUTH"));
    let bad_auth = unauth.auth("wrong-secret").await.unwrap_err();
    assert_eq!(bad_auth.code(), Some("NOAUTH"));

    let auth_res = unauth.auth("secret").await.unwrap();
    assert_eq!(
        auth_res.get("authenticated").and_then(Value::as_bool),
        Some(true)
    );
    assert!(unauth.set("secure.k", "ok").await.unwrap());
    unauth.close();

    // Auto-authenticating via ClientConfig::with_token.
    let authed =
        Client::connect_with_config(ClientConfig::new("127.0.0.1", port).with_token("secret"))
            .await
            .unwrap();
    assert_eq!(authed.get("secure.k").await.unwrap(), Value::from("ok"));
    authed.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_three_node_failover() {
    let Some(bin) = tremula_bin() else {
        return;
    };

    let tmp = TempDirGuard::new("tremula-rust-cluster");
    let store_uri = format!("file://{}", tmp.path.display());
    let ports = allocate_ports(3);

    let mut nodes: Vec<(u16, ChildGuard)> = ports
        .iter()
        .enumerate()
        .map(|(i, &port)| {
            let guard = ChildGuard::spawn(
                &bin,
                &[
                    "--host=127.0.0.1".into(),
                    format!("--port={port}"),
                    format!("--node-name=node{}", i + 1),
                    format!("--store={store_uri}"),
                    "--no-journal".into(),
                    "--shard-depth=sessions=2".into(),
                    "--failover-timeout=60".into(),
                    "--allow-unauthenticated".into(),
                    "--workers=4".into(),
                ],
            );
            (port, guard)
        })
        .collect();

    wait_for_cluster(&ports, 3).await;

    let seeds: Vec<(String, u16)> = ports.iter().map(|&p| ("127.0.0.1".to_owned(), p)).collect();
    let cluster = ClusterClient::connect_with_config(
        ClusterConfig::new(seeds).with_write_timeout(Duration::from_secs(15)),
    )
    .await
    .unwrap();

    // Topology & shard-depth routing check
    assert_eq!(cluster.nodes().len(), 3);
    assert!(cluster.epoch() >= 1);
    let router = cluster.router();
    assert_eq!(router.route("sessions.s1.user").slot, Some(140));
    assert_eq!(router.route("sessions.s2.user").slot, Some(165));

    // Durable & replicated writes + read-your-writes
    assert!(cluster
        .set_with_options(
            "sessions.s1.user",
            "alice",
            SetOptions::new().consistency("durable"),
        )
        .await
        .unwrap());
    assert_eq!(
        cluster.get("sessions.s1.user").await.unwrap(),
        Value::from("alice")
    );

    assert!(cluster
        .set_with_options(
            "sessions.s2.user",
            "bob",
            SetOptions::new().consistency("replicated"),
        )
        .await
        .unwrap());
    assert_eq!(
        cluster.get("sessions.s2.user").await.unwrap(),
        Value::from("bob")
    );

    // Multi-slot pipeline across distinct slots
    let piped = cluster
        .pipeline(&[
            Request::new("set")
                .with_path("sessions.s1.count")
                .with_value(10),
            Request::new("set")
                .with_path("sessions.s2.count")
                .with_value(20),
            Request::new("set")
                .with_path("users.42.name")
                .with_value("zoe"),
            Request::new("incr")
                .with_path("sessions.s1.count")
                .with_value(5),
            Request::new("get").with_path("sessions.s1.count"),
            Request::new("get").with_path("sessions.s2.count"),
            Request::new("get").with_path("users.42.name"),
        ])
        .await
        .unwrap();
    assert_eq!(
        piped,
        vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Int(15),
            Value::Int(15),
            Value::Int(20),
            Value::from("zoe"),
        ]
    );

    // Find the current primary for slot 140 ("sessions.s1") and kill it to exercise failover retry.
    let topo = cluster.cluster_topology().await.unwrap();
    let slot_140_primary_id = topo
        .get("slots")
        .and_then(Value::as_array)
        .and_then(|slots| slots.get(140))
        .and_then(Value::as_map)
        .and_then(|m| m.get("primary"))
        .and_then(Value::as_str)
        .expect("slot 140 primary")
        .to_owned();
    let kill_port = cluster
        .nodes()
        .into_iter()
        .find(|n| n.id == slot_140_primary_id)
        .map(|n| n.port)
        .expect("primary node port");

    if let Some((_, child)) = nodes.iter_mut().find(|(p, _)| *p == kill_port) {
        child.kill_now();
    }

    // Subsequent writes and reads to slot 140 must automatically fail over and succeed.
    let new_count = cluster
        .incr_with_consistency("sessions.s1.count", 7, Some("durable"))
        .await
        .unwrap();
    assert_eq!(new_count, 22);
    assert_eq!(
        cluster.get("sessions.s1.count").await.unwrap(),
        Value::Int(22)
    );
    assert_eq!(
        cluster.get("sessions.s1.user").await.unwrap(),
        Value::from("alice")
    );

    // Multi-slot pipeline also continues working after failover.
    let after_failover = cluster
        .pipeline(&[
            Request::new("set")
                .with_path("sessions.s1.after")
                .with_value("ok"),
            Request::new("set")
                .with_path("sessions.s2.after")
                .with_value("ok"),
            Request::new("get").with_path("sessions.s1.after"),
            Request::new("get").with_path("sessions.s2.after"),
        ])
        .await
        .unwrap();
    assert_eq!(
        after_failover,
        vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::from("ok"),
            Value::from("ok"),
        ]
    );

    cluster.close().await;
}

#[cfg(feature = "serde")]
mod serde_integration {
    use std::collections::{BTreeSet, HashSet};
    use std::time::Duration;

    use serde::{Deserialize, Serialize};
    use tremula::{from_value, Client, ClusterClient, ClusterConfig, SetOptions, Value};

    use super::{
        allocate_ports, tremula_bin, wait_for_cluster, wait_for_server, ChildGuard, TempDirGuard,
    };

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct CartItem {
        sku: String,
        qty: u32,
        price_cents: i64,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Session {
        user: String,
        views: i64,
        #[serde(default)]
        role: String,
        cart: Vec<CartItem>,
        #[serde(default)]
        tags: BTreeSet<String>,
        #[serde(default)]
        note: Option<String>,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct SessionPatch {
        role: String,
        note: Option<String>,
    }

    fn sample_session() -> Session {
        Session {
            user: "alice".to_owned(),
            views: 0,
            role: "user".to_owned(),
            cart: vec![
                CartItem {
                    sku: "KB-01".to_owned(),
                    qty: 1,
                    price_cents: 12_900,
                },
                CartItem {
                    sku: "MS-02".to_owned(),
                    qty: 3,
                    price_cents: 4_500,
                },
            ],
            tags: BTreeSet::from(["beta".to_owned(), "rust".to_owned()]),
            note: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn standalone_serde_object_mapping() {
        let Some(bin) = tremula_bin() else {
            return;
        };
        let port = allocate_ports(1)[0];
        let _server = ChildGuard::spawn(
            &bin,
            &[
                "--host=127.0.0.1".into(),
                format!("--port={port}"),
                "--allow-unauthenticated".into(),
                "--workers=2".into(),
            ],
        );
        wait_for_server(port).await;

        let client = Client::connect("127.0.0.1", port).await.unwrap();

        // Missing path returns Ok(None).
        assert_eq!(
            client.get_as::<Session>("sessions.missing").await.unwrap(),
            None
        );

        // Store typed Session struct with TTL.
        let session = sample_session();
        assert!(client
            .set_typed("sessions.s1", &session, SetOptions::new().ttl_ms(60_000))
            .await
            .unwrap());

        // Surgically increment nested counter on the server.
        assert_eq!(client.incr("sessions.s1.views", 1).await.unwrap(), 1);

        // Fetch back as typed Session and verify views == 1 and nested Vec<CartItem>.
        let loaded = client
            .get_as::<Session>("sessions.s1")
            .await
            .unwrap()
            .expect("session should exist");
        assert_eq!(loaded.user, "alice");
        assert_eq!(loaded.views, 1);
        assert_eq!(loaded.role, "user");
        assert_eq!(loaded.cart, session.cart);
        assert_eq!(loaded.tags, session.tags);
        assert_eq!(loaded.note, None);

        // Merge typed patch without clobbering views or cart.
        let patch = SessionPatch {
            role: "admin".to_owned(),
            note: Some("vip".to_owned()),
        };
        assert!(client
            .merge_typed("sessions.s1", &patch, SetOptions::new())
            .await
            .unwrap());

        let after_merge = client
            .get_as_with_consistency::<Session>("sessions.s1", Some("primary"))
            .await
            .unwrap()
            .expect("session after merge");
        assert_eq!(after_merge.views, 1);
        assert_eq!(after_merge.role, "admin");
        assert_eq!(after_merge.note.as_deref(), Some("vip"));
        assert_eq!(after_merge.cart, session.cart);

        // Verify CBOR Tag 258 Set deserializes seamlessly into HashSet<String>.
        client
            .set_add("sets.roles", vec![Value::from("admin"), Value::from("ops")])
            .await
            .unwrap();
        let raw_set = client
            .call("set.members", Some("sets.roles"), None, None)
            .await
            .unwrap();
        assert!(matches!(raw_set, Value::Set(_)));
        let roles: HashSet<String> = from_value(raw_set).unwrap();
        assert_eq!(roles, HashSet::from(["admin".to_owned(), "ops".to_owned()]));

        client.close();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cluster_serde_object_mapping() {
        let Some(bin) = tremula_bin() else {
            return;
        };

        let tmp = TempDirGuard::new("tremula-rust-serde-cluster");
        let store_uri = format!("file://{}", tmp.path.display());
        let ports = allocate_ports(3);

        let _nodes: Vec<ChildGuard> = ports
            .iter()
            .enumerate()
            .map(|(i, &port)| {
                ChildGuard::spawn(
                    &bin,
                    &[
                        "--host=127.0.0.1".into(),
                        format!("--port={port}"),
                        format!("--node-name=node{}", i + 1),
                        format!("--store={store_uri}"),
                        "--no-journal".into(),
                        "--shard-depth=sessions=2".into(),
                        "--failover-timeout=60".into(),
                        "--allow-unauthenticated".into(),
                        "--workers=4".into(),
                    ],
                )
            })
            .collect();

        wait_for_cluster(&ports, 3).await;

        let seeds: Vec<(String, u16)> =
            ports.iter().map(|&p| ("127.0.0.1".to_owned(), p)).collect();
        let cluster = ClusterClient::connect_with_config(
            ClusterConfig::new(seeds).with_write_timeout(Duration::from_secs(15)),
        )
        .await
        .unwrap();

        assert_eq!(
            cluster.get_as::<Session>("sessions.missing").await.unwrap(),
            None
        );

        let session = sample_session();
        assert!(cluster
            .set_typed(
                "sessions.s1",
                &session,
                SetOptions::new().consistency("durable"),
            )
            .await
            .unwrap());

        assert_eq!(
            cluster
                .incr_with_consistency("sessions.s1.views", 1, Some("durable"))
                .await
                .unwrap(),
            1
        );

        let loaded = cluster
            .get_as::<Session>("sessions.s1")
            .await
            .unwrap()
            .expect("cluster session should exist");
        assert_eq!(loaded.user, "alice");
        assert_eq!(loaded.views, 1);
        assert_eq!(loaded.cart, session.cart);
        assert_eq!(loaded.tags, session.tags);

        let patch = SessionPatch {
            role: "owner".to_owned(),
            note: Some("migrated".to_owned()),
        };
        assert!(cluster
            .merge_typed(
                "sessions.s1",
                &patch,
                SetOptions::new().consistency("durable"),
            )
            .await
            .unwrap());

        let after_merge = cluster
            .get_as_with_consistency::<Session>("sessions.s1", Some("primary"))
            .await
            .unwrap()
            .expect("cluster session after merge");
        assert_eq!(after_merge.views, 1);
        assert_eq!(after_merge.role, "owner");
        assert_eq!(after_merge.note.as_deref(), Some("migrated"));
        assert_eq!(after_merge.cart, session.cart);

        cluster.close().await;
    }
}
