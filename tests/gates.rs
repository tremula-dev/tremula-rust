//! Identities, methods, gates and plugins of a real server, with one node and with several.

mod support;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use support::{allocate_ports, ChildGuard, TempDirGuard};
use tremula::{tremula_map, Client, ClusterClient, PluginAttachOptions, Request};
use tremula::{Map, Result, Subscription, Value};

// Both are from `spec/objects` of the server, where their source is.
const GATEKEEPER: &[u8] = include_bytes!("fixtures/gatekeeper.wasm");
const PROBE: &[u8] = include_bytes!("fixtures/probe.wasm");

struct Nodes {
    ports: Vec<u16>,
    // In this order, so that nobody uses the directory any more when it is deleted.
    _servers: Vec<ChildGuard>,
    _directory: TempDirGuard,
}

/// No default as in the other tests, because an older server doesn't have any of this.
fn tremula_bin() -> Option<PathBuf> {
    let path = std::env::var_os("TREMULA_BIN").map(PathBuf::from);
    let path = path.filter(|path| path.is_file());
    if path.is_none() {
        eprintln!("skipping live integration test: TREMULA_BIN is not set");
    }
    path
}

async fn start(size: usize) -> Option<Nodes> {
    let bin = tremula_bin()?;
    let directory = TempDirGuard::new("tremula-rs-gates");
    let ports = allocate_ports(size);
    let spawn = |port: &u16| {
        let mut args = vec![
            format!("--port={port}"),
            format!("--node-name=node{port}"),
            format!("--store=file://{}/store", directory.path.display()),
        ];
        args.extend(
            "--host=127.0.0.1 --no-journal --workers=2 --slots=16 --failover-timeout=500 \
             --shard-depth=orders=2 --shard-depth=probe=2 --allow-unauthenticated"
                .split_whitespace()
                .map(str::to_owned),
        );
        ChildGuard::spawn(&bin, &args)
    };
    let servers = ports.iter().map(spawn).collect();
    wait_for(&ports, |topology| {
        let has_primary = |slot: &Value| !slot.as_map().unwrap()["primary"].is_null();
        topology["nodes"].as_map().unwrap().len() == size
            && topology["slots"]
                .as_array()
                .unwrap()
                .iter()
                .all(has_primary)
    })
    .await;
    // The storage format that plugins need. The other nodes hear of it a bit later.
    let client = Client::connect("127.0.0.1", ports[0]).await.unwrap();
    client.cluster_upgrade().await.unwrap();
    wait_for(&ports, |topology| topology["format"] == 2.into()).await;
    Some(Nodes {
        ports,
        _servers: servers,
        _directory: directory,
    })
}

/// Waits until that is so for each node.
async fn wait_for(ports: &[u16], condition: impl Fn(&Map) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    for port in ports {
        loop {
            let asked = async {
                Client::connect("127.0.0.1", *port)
                    .await?
                    .cluster_topology()
                    .await
            };
            let topology = asked.await;
            if topology.as_ref().is_ok_and(&condition) {
                break;
            }
            let late = Instant::now() > deadline;
            assert!(!late, "node {port} isn't ready: {topology:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

async fn single(nodes: &Nodes) -> Client {
    Client::connect("127.0.0.1", nodes.ports[0]).await.unwrap()
}

async fn cluster(nodes: &Nodes) -> ClusterClient {
    let seeds = nodes
        .ports
        .iter()
        .map(|port| ("127.0.0.1".to_owned(), *port));
    ClusterClient::connect(seeds.collect()).await.unwrap()
}

#[track_caller]
fn fails<T: std::fmt::Debug>(code: &str, outcome: Result<T>) -> String {
    let error = outcome.unwrap_err();
    assert_eq!(error.code(), Some(code), "{error}");
    let text = error.to_string();
    assert!(text.len() > code.len() + 5, "has no message: {text}");
    text
}

fn secret() -> Map {
    tremula_map! { "state" => "new", "owner" => "ann", "secret" => 7, "x" => 1 }
}

fn modes(list: &Map) -> Vec<(&str, &str)> {
    let plugins = list["plugins"].as_array().unwrap().iter();
    plugins
        .map(|plugin| plugin.as_map().unwrap())
        .map(|plugin| {
            (
                plugin["name"].as_str().unwrap(),
                plugin["mode"].as_str().unwrap(),
            )
        })
        .collect()
}

/// Attaches the gate that lets only the owner of an order write, or read its secret.
macro_rules! attach_rules {
    ($app:expr) => {{
        let component = $app.plugin_put(GATEKEEPER).await.unwrap();
        let settings = $app.plugin_put("rules").await.unwrap();
        let options = PluginAttachOptions::new()
            .component(component)
            .settings(settings);
        $app.plugin_attach("orders.*", "rules", options)
            .await
            .unwrap()
    }};
}

macro_rules! suite {
    ($module:ident, $size:expr) => {
        mod $module {
            use super::*;

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn plugins_are_attached_and_rolled_back_and_detached() {
                let Some(nodes) = start($size).await else {
                    return;
                };
                let app = super::$module(&nodes).await;
                app.set("orders.bad", tremula_map! { "state" => "unknown" })
                    .await
                    .unwrap();
                let component = app.plugin_put(GATEKEEPER).await.unwrap();
                let settings = app.plugin_put("rules").await.unwrap();
                assert_eq!(component.len(), 64);

                let options = PluginAttachOptions::new;
                let incomplete = app.plugin_attach("orders.*", "rules", options()).await;
                fails("BADPLUGIN", incomplete);
                let complete = options().component(&*component).settings(&*settings);
                let result = app
                    .plugin_attach("orders.*", "rules", complete.report(true))
                    .await;
                let result = result.unwrap();
                assert_eq!(result["changed"], true.into());
                assert_eq!(result["unconfirmed"], Value::Array(vec![]));
                assert_eq!(
                    modes(&app.plugin_list().await.unwrap()),
                    [("rules", "report")]
                );
                let checked = app.gate_check(None, None).await.unwrap();
                assert_eq!(
                    (&checked["checked"], &checked["failed"]),
                    (&1.into(), &0.into())
                );
                // It only counts.
                app.set("orders.bad.note", "x").await.unwrap();

                let names = app.plugin_put("name").await.unwrap();
                let strict = || options().settings(&*names).report(false);
                let refused = app.plugin_attach("orders.*", "rules", strict()).await;
                assert!(fails("INVALIDDATA", refused).contains("orders.bad"));
                let forced = app
                    .plugin_attach("orders.*", "rules", strict().force(true))
                    .await;
                let before = forced
                    .unwrap()
                    .remove("before")
                    .unwrap()
                    .into_map()
                    .unwrap();
                assert_eq!(before["refused"], 1.into());
                let found = app.gate_check(Some("orders"), Some(1)).await.unwrap();
                assert_eq!(found["refused"], 1.into());
                let problem = found["problems"].as_array().unwrap()[0].as_map().unwrap();
                assert_eq!(problem["path"], "orders.bad".into());
                fails("REFUSED", app.set("orders.bad.note", "y").await);

                let back = app
                    .plugin_roll_back("orders.*", "rules", false)
                    .await
                    .unwrap();
                assert_eq!(back["changed"], true.into());
                assert_eq!(
                    modes(&app.plugin_list().await.unwrap()),
                    [("rules", "report")]
                );
                let detached = app.plugin_detach("orders.*", "rules").await.unwrap();
                assert_eq!(detached["unconfirmed"], Value::Array(vec![]));
                assert_eq!(modes(&app.plugin_list().await.unwrap()), []);
                let mut deleted = app.plugin_prune().await.unwrap();
                deleted.sort();
                let mut stored = vec![component, settings, names];
                stored.sort();
                assert_eq!(deleted, stored);
                assert!(app.plugin_prune().await.unwrap().is_empty());
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn methods_are_called() {
                let Some(nodes) = start($size).await else {
                    return;
                };
                let app = super::$module(&nodes).await;
                fails(
                    "NOCLASS",
                    app.call_method("probe.p1.incr", None, None).await,
                );
                let component = app.plugin_put(PROBE).await.unwrap();
                let options = PluginAttachOptions::new().component(component);
                app.plugin_attach("probe.*", "probe", options)
                    .await
                    .unwrap();
                let ann = app.with_identity("ann").unwrap();
                for i in 0..6 {
                    let method = |name| format!("probe.p{i}.{name}");
                    let first = app.call_method(&method("incr"), None, None).await.unwrap();
                    let level = Some("eventual");
                    let second = app.call_method(&method("incr"), None, level).await.unwrap();
                    assert_eq!((first, second), (1.into(), 2.into()));
                    let arguments = tremula_map! { "a" => vec![Value::Int(1), "x".into()] };
                    let echo = app
                        .call_method(&method("echo"), Some(arguments.clone()), None)
                        .await;
                    assert_eq!(echo.unwrap(), Value::Map(arguments));
                    let nobody = app.call_method(&method("who"), None, None).await.unwrap();
                    assert_eq!(nobody, Value::Null);
                    let somebody = ann.call_method(&method("who"), None, None).await.unwrap();
                    assert_eq!(somebody, "ann".into());
                    let number = app
                        .get_with_consistency(&method("number"), Some("primary"))
                        .await;
                    assert_eq!(number.unwrap(), 2.into());
                }
                let refused = app
                    .call_method("probe.p1.change_and_refuse", None, None)
                    .await;
                assert!(fails("REFUSED", refused).contains("no: on purpose"));
                let id = Value::Map(tremula_map! { "id" => 1, "roles" => vec![Value::from("a")] });
                for identity in [0.into(), "".into(), false.into(), id] {
                    let view = app.with_identity(identity.clone()).unwrap();
                    let who = view.call_method("probe.p1.who", None, None).await.unwrap();
                    assert_eq!(who, identity);
                }
                // The server has no batches with calls.
                let call = Request::new("call").with_path("probe.p1.incr");
                fails("BADREQUEST", app.batch(&[call], &[], None, None).await);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_gate_decides_by_the_identity() {
                let Some(nodes) = start($size).await else {
                    return;
                };
                let app = super::$module(&nodes).await;
                attach_rules!(app);
                let ann = app.with_identity("ann").unwrap();
                let bob = app.with_identity("bob").unwrap();
                let primary = Some("primary");
                for i in 0..6 {
                    let order = format!("orders.o{i}");
                    let at = |name| format!("{order}.{name}");
                    let write = |n: i64| Request::new("set").with_path(at("x")).with_value(n);
                    let read = Request::new("get")
                        .with_path(at("x"))
                        .with_opt("consistency", "primary");
                    app.set(&order, secret()).await.unwrap();
                    macro_rules! is_allowed {
                        ($client:expr) => {
                            $client.set(&at("note"), "here").await.unwrap();
                            let got = $client.get_with_consistency(&at("secret"), primary).await;
                            assert_eq!(got.unwrap(), 7.into());
                            $client.batch(&[write(1)], &[], None, None).await.unwrap();
                            assert_eq!(
                                $client.pipeline(std::slice::from_ref(&read)).await.unwrap(),
                                [1.into()]
                            );
                        };
                    }
                    is_allowed!(app);
                    is_allowed!(ann);

                    fails(
                        "DENIED",
                        bob.get_with_consistency(&at("secret"), primary).await,
                    );
                    fails("DENIED", bob.get_with_consistency(&order, primary).await);
                    fails("DENIED", bob.set(&at("x"), 2).await);
                    fails("DENIED", bob.call_request(&write(2)).await);
                    let ann = Some(tremula_map! { "identity" => "ann" });
                    fails(
                        "DENIED",
                        bob.call("set", Some(&at("x")), Some(2.into()), ann).await,
                    );
                    fails("DENIED", bob.batch(&[write(2)], &[], None, None).await);
                    fails(
                        "DENIED",
                        bob.pipeline(&[Request::new("ping"), write(2)]).await,
                    );
                    #[cfg(feature = "serde")]
                    {
                        let typed = bob
                            .get_as_with_consistency::<i64>(&at("secret"), primary)
                            .await;
                        fails("DENIED", typed);
                        fails(
                            "DENIED",
                            bob.set_typed(&at("x"), &2, Default::default()).await,
                        );
                    }
                    let public = bob.get_with_consistency(&at("x"), primary).await.unwrap();
                    assert_eq!(public, 1.into());
                }
                // One pipeline for several slots.
                let path = |i| format!("orders.o{i}.x");
                let set = |i| Request::new("set").with_path(path(i)).with_value(3);
                let get = |i| {
                    Request::new("get")
                        .with_path(path(i))
                        .with_opt("consistency", "primary")
                };
                fails(
                    "DENIED",
                    bob.pipeline(&(0..6).map(set).collect::<Vec<_>>()).await,
                );
                let values = app
                    .pipeline(&(0..6).map(get).collect::<Vec<_>>())
                    .await
                    .unwrap();
                assert_eq!(values, vec![Value::Int(1); 6]);

                fails("REFUSED", app.set("orders.o1.state", "sent").await);
                fails("NOPERM", bob.plugin_list().await);
                fails("NOPERM", bob.gate_check(None, None).await);
                assert_eq!(bob.hello().await.unwrap()["server"], "tremula".into());
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn subscriptions_show_only_what_is_allowed() {
                let Some(nodes) = start($size).await else {
                    return;
                };
                let app = super::$module(&nodes).await;
                attach_rules!(app);
                app.set("orders.o1", secret()).await.unwrap();
                app.set("orders.o2", secret()).await.unwrap();
                show_only_what_is_allowed(&single(&nodes).await).await;
            }
        }
    };
}

suite!(single, 1);
suite!(cluster, 3);

/// What isn't there for a cluster client.
async fn show_only_what_is_allowed(client: &Client) {
    let bob = client.with_identity("bob").unwrap();
    let primary = Some("primary");
    let handle = bob.prepare_path("orders.o1.secret").await.unwrap();
    assert_eq!(
        client.get_plan(&handle, None, primary).await.unwrap(),
        7.into()
    );
    fails("DENIED", bob.get_plan(&handle, None, primary).await);
    fails("DENIED", bob.live_query("orders.o1.secret").await);

    let path = Some("orders.o1.x");
    bob.send_no_reply("set", path, Some(9.into()), None)
        .await
        .unwrap();
    let kept = client.get_with_consistency("orders.o1.x", primary).await;
    assert_eq!(kept.unwrap(), 1.into());

    let mut his = bob.watch("orders").await.unwrap();
    let mut everything = client.watch("orders").await.unwrap();
    let mut query = bob.live_query("orders.o2.x").await.unwrap();
    assert_eq!(next(&mut query).await["event"], "initial".into());
    client.set("orders.o1.secret", 8).await.unwrap();
    client.set("orders.o2.x", 5).await.unwrap();
    assert_eq!(
        next(&mut everything).await["path"],
        "orders.o1.secret".into()
    );
    assert_eq!(next(&mut everything).await["path"], "orders.o2.x".into());
    assert_eq!(next(&mut his).await["path"], "orders.o2.x".into());
    assert_eq!(next(&mut query).await["value"], 5.into());
    assert!(bob.unsubscribe(&mut his).await.unwrap());
    assert!(client.unsubscribe(&mut query).await.unwrap());
    assert!(client.unsubscribe(&mut everything).await.unwrap());
}

async fn next(events: &mut Subscription) -> Map {
    let event = events.recv_timeout(Duration::from_secs(5)).await;
    event.expect("an event").into_map().unwrap()
}
