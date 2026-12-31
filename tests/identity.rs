//! What is sent, and how often, as seen by a server that says yes to everything.

mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use support::{topology, FakeServer};
use tremula::{tremula_map, Client, ClusterClient, ClusterConfig, ExpireOptions, Map, Request};
use tremula::{IdentifiedClient, PluginAttachOptions, SetOptions, StreamAddOptions, TsAddOptions};
use tremula::{TremulaError, Value};

fn ada() -> Value {
    Value::Map(tremula_map! { "user" => 17 })
}

/// Another one, which a caller could give by mistake.
fn wrong() -> Option<Map> {
    Some(tremula_map! { "identity" => "bob", "consistency" => "primary" })
}

async fn connected(server: &FakeServer) -> Client {
    Client::connect("127.0.0.1", server.listen().await)
        .await
        .unwrap()
}

/// A cluster of one node that gives these answers.
async fn clustered(
    answers: impl Fn(&Request) -> Option<Value> + Send + Sync + 'static,
) -> (FakeServer, ClusterClient) {
    let port = Arc::new(AtomicU16::new(0));
    let known = Arc::clone(&port);
    let server = FakeServer::new(move |request| match request.op.as_str() {
        "cluster.topology" => Some(topology(&[known.load(Ordering::SeqCst)])),
        _ => answers(request),
    });
    port.store(server.listen().await, Ordering::SeqCst);
    let seeds = vec![("127.0.0.1".to_owned(), port.load(Ordering::SeqCst))];
    let config = ClusterConfig::new(seeds).with_write_timeout(Duration::from_secs(1));
    let cluster = ClusterClient::connect_with_config(config).await.unwrap();
    server.take();
    (server, cluster)
}

fn error(code: &str) -> Option<Value> {
    Some(Value::Map(
        tremula_map! { "code" => code, "message" => "on purpose" },
    ))
}

fn identity(request: &Request) -> Option<&Value> {
    request.opts.as_ref()?.get("identity")
}

/// Everything that all clients can do. The answers are of the wrong type for most of it, which doesn't matter.
macro_rules! do_everything {
    ($client:expr) => {{
        let c = &$client;
        let one = || vec![Value::Int(1)];
        let _ = c.call("raw", Some("a"), None, wrong()).await;
        let _ = c
            .call_request(&Request::new("raw.request").with_opts(wrong().unwrap()))
            .await;
        let _ = c
            .pipeline(&[
                Request::new("piped").with_path("a"),
                Request::new("set").with_path("b").with_value(1),
            ])
            .await;
        let _ = c.hello().await;
        let _ = c.ping(None).await;
        let _ = c.info().await;
        let _ = c.metrics().await;
        let _ = c.dbsize().await;
        let _ = c.flush().await;
        let _ = c.save(true).await;
        let _ = c.memory_usage("a").await;
        let _ = c.memory_stats().await;
        let _ = c.memory_top(1).await;
        let _ = c.shard_set_depth("a", 2).await;
        let _ = c.shard_del_depth("a").await;
        let _ = c.shard_rules().await;
        let _ = c.shard_route("a").await;
        let _ = c.shard_stats().await;
        let _ = c.cluster_topology().await;
        let _ = c.cluster_drain(None).await;
        let _ = c.cluster_upgrade().await;
        let _ = c.get("a").await;
        let _ = c.get_meta("a").await;
        let _ = c.set("a", 1).await;
        let _ = c
            .set_with_options("a", 1, SetOptions::new().ttl_ms(5))
            .await;
        let _ = c.merge("a", tremula_map! { "b" => 1 }).await;
        let _ = c.del("a").await;
        let _ = c.exists("a").await;
        let _ = c.node_type("a").await;
        let _ = c.children(None).await;
        let _ = c.incr("a", 1).await;
        let _ = c.decr("a", 2).await;
        let _ = c.incr_float("a", 1.5).await;
        let _ = c.toggle("a").await;
        let _ = c.expire("a", ExpireOptions::ttl_ms(5)).await;
        let _ = c.persist("a").await;
        let _ = c.touch("a").await;
        let _ = c.pttl("a").await;
        let _ = c.ttl("a").await;
        let _ = c
            .batch(&[Request::new("get").with_path("a")], &[], None, None)
            .await;
        let _ = c.lease_acquire("a", 5, "me").await;
        let _ = c.lease_renew("a", 1, 5).await;
        let _ = c.lease_release("a", 1).await;
        let _ = c.list_push("a", one(), true).await;
        let _ = c.list_pop("a", false).await;
        let _ = c.list_range("a", 0, -1).await;
        let _ = c.list_len("a").await;
        let _ = c.set_add("a", one()).await;
        let _ = c.set_rem("a", one()).await;
        let _ = c.set_members("a").await;
        let _ = c.set_is_member("a", 1).await;
        let _ = c.set_card("a").await;
        let _ = c.zset_add("a", vec![(Value::Int(1), 1.0)]).await;
        let _ = c.zset_rem("a", one()).await;
        let _ = c.zset_score("a", 1).await;
        let _ = c.zset_rank("a", 1, false).await;
        let _ = c.zset_range("a", 0, -1, false).await;
        let _ = c.zset_range_by_score("a", None, None, None, false).await;
        let _ = c.zset_incr("a", 1, 1.0).await;
        let _ = c.zset_card("a").await;
        let _ = c.zset_pop_min("a", None).await;
        let _ = c.zset_pop_max("a", None).await;
        let _ = c.stream_add("a", None, StreamAddOptions::new()).await;
        let _ = c.stream_range("a", "-", "+", None).await;
        let _ = c.stream_len("a").await;
        let _ = c.stream_trim("a", Some(1), None).await;
        let _ = c.stream_group_create("a", "g", "$", true).await;
        let _ = c.stream_group_read("a", "g", "c", 1).await;
        let _ = c.stream_group_ack("a", "g", &["1-1"]).await;
        let _ = c.stream_group_pending("a", "g", None).await;
        let _ = c.bloom_add("a", one(), None, None).await;
        let _ = c.bloom_exists("a", 1).await;
        let _ = c.bloom_info("a").await;
        let _ = c.hll_add("a", one()).await;
        let _ = c.hll_count("a").await;
        let _ = c.hll_merge("a", &["b"]).await;
        let _ = c.ts_add("a", 1.0, TsAddOptions::new()).await;
        let _ = c.ts_range("a", None, None).await;
        let _ = c.ts_latest("a").await;
        let _ = c.ts_aggregate("a", "avg", 5, None, None).await;
        let _ = c.ts_len("a").await;
        let _ = c.bit_get("a", 1).await;
        let _ = c.bit_set("a", 1, 1).await;
        let _ = c.bit_count("a", None, None).await;
        let _ = c.bit_op("a", "and", &["b"]).await;
        let _ = c.index_create("i", "a", "f").await;
        let _ = c.index_drop("i").await;
        let _ = c.index_list().await;
        let _ = c.index_query("i", 1, true).await;
        let _ = c.call_method("a.b", None, None).await;
        let _ = c.gate_check(None, None).await;
        let _ = c.plugin_put("x").await;
        let _ = c
            .plugin_attach("a.*", "x", PluginAttachOptions::new())
            .await;
        let _ = c.plugin_roll_back("a.*", "x", false).await;
        let _ = c.plugin_detach("a.*", "x").await;
        let _ = c.plugin_list().await;
        let _ = c.plugin_prune().await;
        #[cfg(feature = "serde")]
        {
            let _ = c.get_as::<i64>("a").await;
            let _ = c.set_typed("a", &1, SetOptions::new()).await;
            let _ = c.merge_typed("a", &1, SetOptions::new()).await;
        }
    }};
}

/// What only a single connection can do.
async fn do_the_rest(client: &IdentifiedClient) {
    let raw = Request::new("flagged").with_opts(wrong().unwrap());
    let _ = client.call_request_with_flags(&raw, true, None).await;
    let _ = client
        .send_no_reply("unanswered", None, None, wrong())
        .await;
    let _ = client
        .call_plan("planned", b"PI", None, None, wrong())
        .await;
    let _ = client.prepare_path("a").await;
    let _ = client.prepare_plan(b"PI").await;
    let _ = client.get_plan(b"PH", None, None).await;
    let _ = client.set_plan(b"PH", 1, None, SetOptions::new()).await;
    let _ = client.del_plan(b"PH", None, None).await;
    let _ = client.exists_plan(b"PH", None, None).await;
    let _ = client.incr_plan(b"PH", 1, None, None).await;
    client.watch("a").await.unwrap();
    client.stream_follow("a", "$").await.unwrap();
    client.live_query("a").await.unwrap();
    client.ping(None).await.unwrap();
}

/// The names of all operations in the source, so that this fails if a new one isn't tried above.
fn known_operations(connection: bool) -> BTreeSet<String> {
    let source = include_str!("../src/operations.rs");
    let start = source.find("macro_rules! operations").unwrap();
    let mut end = source.find("macro_rules! connection_operations").unwrap();
    if connection {
        end = source.len();
    }
    let words: Vec<&str> = source[start..end].split('"').collect();
    let sends = ["Request::new(", ".call(", "call_plan(", "plugin_request("];
    let calls = words.windows(2).filter(|pair| {
        let before = pair[0].trim_end();
        sends.iter().any(|send| before.ends_with(send))
    });
    calls.map(|pair| pair[1].to_owned()).collect()
}

fn check(seen: &[Request], connection: bool) {
    let ops: BTreeSet<String> = seen.iter().map(|request| request.op.clone()).collect();
    let missing: Vec<_> = known_operations(connection)
        .difference(&ops)
        .cloned()
        .collect();
    assert!(missing.is_empty(), "not tried: {missing:?}");
    assert!(ops.len() > 80);
    for request in seen {
        // The cluster client itself asks for this, too.
        if request.op == "cluster.topology" && request.opts.is_none() {
            continue;
        }
        assert_eq!(identity(request), Some(&ada()), "{request:?}");
        if request.op == "batch" {
            let get = Value::Array(vec!["get".into(), "a".into()]);
            assert_eq!(request.value, Some(Value::Array(vec![get])));
        }
        if request.op == "raw" {
            assert_eq!(
                request.opts.as_ref().unwrap()["consistency"],
                "primary".into()
            );
        }
    }
}

#[tokio::test]
async fn everything_on_a_connection_has_the_identity() {
    let server = FakeServer::new(|_| Some(Value::Bool(true)));
    let client = connected(&server).await;
    let ada = client.with_identity(ada()).unwrap();
    do_everything!(ada);
    do_the_rest(&ada).await;
    check(&server.take(), true);

    // Only this view has it, also at the same time.
    let (one, other) = tokio::join!(client.get("a"), ada.get("b"));
    one.and(other).unwrap();
    for request in server.take() {
        let expected = request.text_path() == Some("b");
        assert_eq!(identity(&request).is_some(), expected);
    }
}

#[tokio::test]
async fn everything_in_a_cluster_has_the_identity() {
    let (server, cluster) = clustered(|_| Some(Value::Bool(true))).await;
    do_everything!(cluster.with_identity(ada()).unwrap());
    let seen = server.take();
    check(&seen, false);
    let call = seen.iter().find(|request| request.op == "call").unwrap();
    assert!(call.opts.as_ref().unwrap().contains_key("write_id"));
    cluster.get("a").await.unwrap();
    assert!(server
        .take()
        .iter()
        .all(|request| identity(request).is_none()));
}

#[tokio::test]
async fn there_is_no_identity_that_is_null() {
    let server = FakeServer::new(|_| Some(Value::Bool(true)));
    let client = connected(&server).await;
    assert!(client.with_identity(Value::Null).is_err());
    assert!(client.with_identity(None::<i64>).is_err());
    #[cfg(feature = "serde")]
    assert!(client
        .with_identity(tremula::to_value(&None::<i64>).unwrap())
        .is_err());
    let (_, cluster) = clustered(|_| None).await;
    assert!(cluster.with_identity(None::<&str>).is_err());

    // These are something, though.
    for value in [
        Value::Bool(false),
        Value::Int(0),
        "".into(),
        Value::Array(vec![]),
    ] {
        client
            .with_identity(value.clone())
            .unwrap()
            .get("a")
            .await
            .unwrap();
        assert_eq!(identity(&server.take()[0]), Some(&value));
    }
}

#[tokio::test]
async fn a_view_says_nothing_about_the_user_in_logs() {
    let server = FakeServer::new(|_| None);
    let client = connected(&server).await;
    let view = client.with_identity("secret").unwrap();
    assert!(!format!("{view:?}").contains("secret"));
}

#[tokio::test]
async fn repeated_requests_keep_the_identity() {
    let tries = AtomicUsize::new(0);
    let (server, cluster) = clustered(move |_| match tries.fetch_add(1, Ordering::SeqCst) % 2 {
        0 => error("TRYAGAIN"),
        _ => Some(Value::Bool(true)),
    })
    .await;
    let view = cluster.with_identity(ada()).unwrap();
    view.get("a").await.unwrap();
    view.call_method("a.b", None, None).await.unwrap();
    view.pipeline(&[Request::new("set").with_path("a").with_value(1)])
        .await
        .unwrap();
    let mut seen = server.take();
    seen.retain(|request| request.op != "cluster.topology");
    assert_eq!(seen.len(), 6);
    assert!(seen.iter().all(|request| identity(request) == Some(&ada())));
    for pair in seen.chunks(2) {
        assert_eq!(pair[0], pair[1], "with the same write_id");
    }
}

#[tokio::test]
async fn only_what_is_given_is_sent() {
    let server = FakeServer::new(|_| Some(Value::Map(tremula_map! { "digest" => "d" })));
    let client = connected(&server).await;
    let attach = |opts| client.plugin_attach("a.*", "x", opts);
    attach(PluginAttachOptions::new()).await.unwrap();
    let all = PluginAttachOptions::new()
        .component("c")
        .settings("s")
        .report(false);
    attach(all.instructions(5).isolated(false).force(true))
        .await
        .unwrap();
    client.plugin_roll_back("a.*", "x", false).await.unwrap();
    client.gate_check(None, None).await.unwrap();
    assert_eq!(client.plugin_put(vec![1, 2]).await.unwrap(), "d");
    let seen = server.take();
    let base = tremula_map! { "pattern" => "a.*", "name" => "x" };
    assert_eq!(seen[0].opts, Some(base.clone()));
    let mut full = base.clone();
    full.extend(tremula_map! {
        "component" => "c", "settings" => "s", "mode" => "enforce", "instructions" => 5, "isolated" => false, "force" => true,
    });
    assert_eq!(seen[1].opts, Some(full));
    let mut former = base;
    former.insert("former".into(), true.into());
    assert_eq!(seen[2].opts, Some(former));
    assert_eq!(
        seen[3],
        Request::new("gate.check")
            .with_path(".")
            .with_opt("examples", 20)
    );
    assert_eq!(seen[4].value, Some(Value::Bytes(vec![1, 2])));
}

fn roll_back() -> Request {
    let opts = tremula_map! { "pattern" => "a.*", "name" => "x", "former" => true };
    Request::new("plugin.attach").with_opts(opts)
}

fn count(seen: &[Request], op: &str) -> usize {
    seen.iter().filter(|request| request.op == op).count()
}

#[tokio::test]
async fn going_back_is_never_repeated() {
    let (server, cluster) = clustered(|_| error("TRYAGAIN")).await;
    let outcome = cluster.plugin_roll_back("a.*", "x", false).await;
    assert_eq!(outcome.unwrap_err().code(), Some("TRYAGAIN"));
    assert_eq!(count(&server.take(), "plugin.attach"), 1);
    let view = cluster.with_identity("ann").unwrap();
    view.call_request(&roll_back()).await.unwrap_err();
    assert_eq!(count(&server.take(), "plugin.attach"), 1);
    let get = Request::new("get").with_path("a");
    for requests in [vec![roll_back()], vec![get.clone(), roll_back(), get]] {
        let outcome = cluster.pipeline(&requests).await;
        assert_eq!(outcome.unwrap_err().code(), Some("TRYAGAIN"));
        assert_eq!(count(&server.take(), "plugin.attach"), 1);
    }
    // Attaching can be repeated, because it changes nothing the second time.
    cluster
        .plugin_attach("a.*", "x", PluginAttachOptions::new())
        .await
        .unwrap_err();
    assert!(count(&server.take(), "plugin.attach") > 1);
}

#[tokio::test]
async fn only_the_others_are_repeated_once_plugins_were_changed() {
    let tries = AtomicUsize::new(0);
    let (server, cluster) = clustered(move |request| match request.op.as_str() {
        "get" if tries.fetch_add(1, Ordering::SeqCst) < 2 => error("TRYAGAIN"),
        "get" => Some(Value::Int(5)),
        _ => Some("done".into()),
    })
    .await;
    let get = Request::new("get").with_path("a");
    let results = cluster.pipeline(&[get, roll_back()]).await.unwrap();
    assert_eq!(results, vec![Value::Int(5), "done".into()]);
    let seen = server.take();
    let counts = (count(&seen, "get"), count(&seen, "plugin.attach"));
    assert_eq!(counts, (3, 1));
}

#[tokio::test]
async fn an_error_of_a_plugin_change_stays_while_others_are_repeated() {
    for op in ["plugin.attach", "plugin.detach", "plugin.prune"] {
        for code in ["TRYAGAIN", "BADPLUGIN"] {
            let tries = AtomicUsize::new(0);
            let (server, cluster) = clustered(move |request| {
                let goes_back = request.opts.as_ref().unwrap().contains_key("former");
                match request.op.as_str() {
                    "set" if tries.fetch_add(1, Ordering::SeqCst) == 0 => error("TRYAGAIN"),
                    "set" => Some(true.into()),
                    _ if goes_back => Some("back".into()),
                    _ => error(code),
                }
            })
            .await;
            let opts = tremula_map! { "pattern" => "a.*", "name" => "x" };
            let change = Request::new(op).with_opts(opts);
            let set = Request::new("set").with_path("a").with_value(1);
            let outcome = cluster.pipeline(&[change, roll_back(), set]).await;
            assert_eq!(outcome.unwrap_err().code(), Some(code));
            let mut seen = server.take();
            seen.retain(|request| request.op != "cluster.topology");
            let ops: Vec<_> = seen.iter().map(|request| &*request.op).collect();
            assert_eq!(ops, [op, "plugin.attach", "set", "set"]);
        }
    }
}

#[tokio::test]
async fn going_back_is_not_repeated_after_a_lost_connection() {
    // Accepts requests after the topology, and hangs up.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let asked = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                while let Ok(frame) = tremula::Frame::read_async(&mut stream).await {
                    let request = Request::decode_cbor(&frame.payload).unwrap();
                    if request.op != "cluster.topology" {
                        counter.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    let payload = tremula::cbor::encode_value(&topology(&[port]));
                    let kind = tremula::FrameType::Response;
                    let reply =
                        tremula::Frame::new(kind, tremula::FrameFlags::NONE, frame.id, payload);
                    let bytes = reply.encode().unwrap();
                    tokio::io::AsyncWriteExt::write_all(&mut stream, &bytes)
                        .await
                        .unwrap();
                }
            });
        }
    });
    let cluster = ClusterClient::connect(vec![("127.0.0.1".into(), port)])
        .await
        .unwrap();
    let outcome = cluster.plugin_roll_back("a.*", "x", false).await;
    assert!(
        matches!(outcome, Err(TremulaError::Closed(_))),
        "{outcome:?}"
    );
    assert_eq!(asked.swap(0, Ordering::SeqCst), 1);
    for request in [
        roll_back(),
        Request::new("plugin.detach"),
        Request::new("plugin.prune"),
    ] {
        assert!(cluster.pipeline(&[request]).await.is_err());
        assert_eq!(asked.swap(0, Ordering::SeqCst), 1);
    }
    assert!(cluster.plugin_list().await.is_err());
    assert_eq!(asked.load(Ordering::SeqCst), 8);
}

#[tokio::test]
async fn a_closed_cluster_client_opens_no_connection() {
    let (server, cluster) = clustered(|_| None).await;
    let view = cluster.with_identity("ann").unwrap();
    let waiting = {
        let cluster = cluster.clone();
        tokio::spawn(async move { cluster.set("a", 1).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    cluster.close().await;
    let outcome = tokio::time::timeout(Duration::from_secs(2), waiting).await;
    assert!(outcome.expect("must end").unwrap().is_err());
    server.take();
    assert!(cluster.get("a").await.is_err());
    assert!(view.set("a", 1).await.is_err());
    assert!(cluster.pipeline(&[roll_back()]).await.is_err());
    assert!(cluster.refresh().await.is_err());
    assert_eq!(server.take(), vec![]);
}

#[tokio::test]
async fn changing_plugins_may_take_longer_than_other_requests() {
    let server = FakeServer::new(|request| {
        std::thread::sleep(Duration::from_millis(150));
        Some(Value::Map(tremula_map! { "op" => request.op.clone() }))
    });
    let mut config = tremula::ClientConfig::new("127.0.0.1", server.listen().await);
    config.request_timeout = Some(Duration::from_millis(50));
    let client = Client::connect_with_config(config).await.unwrap();
    client.plugin_detach("a.*", "x").await.unwrap();
    let outcome = client.info().await;
    assert!(matches!(outcome, Err(TremulaError::Timeout)));
}

#[tokio::test]
async fn plugins_are_changed_by_one_node_in_a_pipeline() {
    let ports = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut servers = Vec::new();
    for _ in 0..3 {
        let known = Arc::clone(&ports);
        let server = FakeServer::new(move |request| match request.op.as_str() {
            "cluster.topology" => Some(topology(&known.lock().unwrap())),
            _ => Some(true.into()),
        });
        let port = server.listen().await;
        ports.lock().unwrap().push(port);
        servers.push(server);
    }
    let port = ports.lock().unwrap()[0];
    let seeds = vec![("127.0.0.1".into(), port)];
    let cluster = ClusterClient::connect(seeds).await.unwrap();
    let mut used = BTreeSet::new();
    for round in 0..20 {
        let ops = ["plugin.put", "plugin.attach", "flush", "plugin.list"];
        let mut requests: Vec<_> = ops.into_iter().map(Request::new).collect();
        requests.insert(2, roll_back());
        // This has another way to a node.
        requests.retain(|request| request.op != "flush" || round % 2 == 0);
        requests.push(Request::new("plugin.detach"));
        requests.push(Request::new("plugin.prune"));
        cluster.pipeline(&requests).await.unwrap();
        requests.retain(|request| request.op != "flush");
        for (index, server) in servers.iter().enumerate() {
            let mut seen = server.take();
            seen.retain(|request| request.op.starts_with("plugin."));
            if !seen.is_empty() {
                used.insert(index);
                assert_eq!(seen, requests);
            }
        }
    }
    assert!(used.len() > 1, "any node will do");
}
