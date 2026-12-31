# tremula-rust

Official async Rust client SDK for [Tremula](https://github.com/stephenbelanger/tremula).

## Features

- **Native binary CBOR wire protocol** — self-contained restricted RFC 8949 CBOR codec with first-class support for Tag 258 Sets and Tag 0 / Tag 1 RFC 3339 Timestamps.
- **Async multiplexed `Client`** — built on `tokio` with TCP (`TCP_NODELAY`), TLS (`rustls`), and Unix domain socket transports, out-of-order reply demultiplexing, coalesced `pipeline`, `NO_REPLY` fire-and-forget writes, prepared path handles (`"PH"`), and live push subscriptions (`watch`, `stream_follow`, `live_query`).
- **Topology-aware `ClusterClient`** — automatic `cluster.topology` discovery and refresh, FNV-1a 64-bit slot routing with namespace shard-depth rules, 1,500 ms read-your-writes stickiness, per-slot idempotent `write_id` failover retries, and parallel multi-slot pipelining.
- **First-class `serde` object mapping** — enabled by default via the `serde` feature (opt out with `default-features = false`), providing `to_value` / `from_value`, `Serialize` + `Deserialize` for `Value`, and typed `get_as`, `get_as_with_consistency`, `set_typed`, and `merge_typed` on both `Client` and `ClusterClient`.
- **Full Tremula operation surface** — tree CRUD, filter queries, atomic guarded batches, fenced leases, lists, sets, sorted sets, streams + consumer groups, Bloom filters, HyperLogLog, time series + aggregation, bitmaps, and secondary indexes, each with an optional consistency level (`get_with_consistency` etc.).
- **Identities, gates, and plugins** — requests on behalf of users, methods of objects, and WebAssembly components that are attached while the cluster is in use.

## Installation

Add `tremula` to your `Cargo.toml`:

```toml
[dependencies]
tremula = "0.1"
tokio = { version = "1", features = ["full"] }
```

## Quick Start (Standalone)

```rust
use tremula::{tremula_map, Client, SetOptions, Value};

#[tokio::main]
async fn main() -> tremula::Result<()> {
    let client = Client::connect("127.0.0.1", 7420).await?;

    assert_eq!(client.ping(None).await?, Value::from("pong"));

    client
        .set_with_options(
            "sessions.s1",
            tremula_map! {
                "user" => "alice",
                "visits" => 1,
            },
            SetOptions::new().ttl_ms(60_000),
        )
        .await?;

    let visits = client.incr("sessions.s1.visits", 1).await?;
    println!("visits = {visits}");

    // Live watch subscription
    let mut sub = client.watch("sessions.s1").await?;
    client.set("sessions.s1.role", "admin").await?;
    if let Some(event) = sub.recv().await {
        println!("watch event: {event}");
    }
    client.unsubscribe(&mut sub).await?;

    client.close();
    Ok(())
}
```

## Quick Start (Cluster)

```rust
use std::time::Duration;
use tremula::{ClusterClient, ClusterConfig, Request, SetOptions};

#[tokio::main]
async fn main() -> tremula::Result<()> {
    let config = ClusterConfig::new(vec![
        ("127.0.0.1".into(), 7421),
        ("127.0.0.1".into(), 7422),
        ("127.0.0.1".into(), 7423),
    ])
    .with_write_timeout(Duration::from_secs(10));

    let cluster = ClusterClient::connect_with_config(config).await?;

    // Durable write with automatic idempotent write_id retries on failover
    cluster
        .set_with_options(
            "sessions.s1.user",
            "alice",
            SetOptions::new().consistency("durable"),
        )
        .await?;

    // Read-your-writes sticks to the slot primary for 1,500 ms
    let user = cluster.get("sessions.s1.user").await?;
    println!("user = {user}");

    // Multi-slot parallel pipeline
    let replies = cluster
        .pipeline(&[
            Request::new("set").with_path("sessions.s1.n").with_value(1),
            Request::new("set").with_path("sessions.s2.n").with_value(2),
            Request::new("get").with_path("sessions.s1.n"),
            Request::new("get").with_path("sessions.s2.n"),
        ])
        .await?;
    println!("pipeline results: {replies:?}");

    cluster.close().await;
    Ok(())
}
```

## `serde` Object Mapping

The `serde` feature is enabled by default (disable it with `default-features = false` in `Cargo.toml` if you only need untyped `Value` operations). Both `Client` and `ClusterClient` support typed reads, writes, and partial merges directly to/from any `Serialize` / `Deserialize` Rust type, while still letting you surgically mutate nested paths on the server:

```rust
use serde::{Deserialize, Serialize};
use tremula::{Client, SetOptions};

#[derive(Debug, Serialize, Deserialize)]
struct CartItem {
    sku: String,
    qty: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct Session {
    user: String,
    #[serde(default)]
    views: i64,
    cart: Vec<CartItem>,
}

#[tokio::main]
async fn main() -> tremula::Result<()> {
    let client = Client::connect("127.0.0.1", 7420).await?;

    let session = Session {
        user: "alice".into(),
        views: 0,
        cart: vec![CartItem { sku: "KB-01".into(), qty: 1 }],
    };

    client
        .set_typed("sessions.s1", &session, SetOptions::new().ttl_ms(60_000))
        .await?;

    // Surgically update a nested field without rewriting the whole document
    client.incr("sessions.s1.views", 1).await?;

    if let Some(updated) = client.get_as::<Session>("sessions.s1").await? {
        assert_eq!(updated.views, 1);
        assert_eq!(updated.cart.len(), 1);
    }

    client.close();
    Ok(())
}
```

You can also convert values directly in memory with `tremula::to_value` and `tremula::from_value`, and `Value` itself implements `serde::Serialize` and `serde::Deserialize`.

## Users, Gates and Methods

Gates decide on the server who may do what with an object (see `guides/GATES.md` of the server). A client on behalf of a user sends the identity of that user with everything it does, including pipelines, batches and subscriptions:

```rust
let ada = client.with_identity(tremula_map! { "user" => 17 })?;
ada.get("orders.1").await?; // an error with the code DENIED if that isn't for them
```

The identity can be any `Value`, and only the gates know what it means. A request without one is from the application itself, so `with_identity(Value::Null)` is an error. `ClusterClient` has the same. The view uses the connections of its client, can't close them, and replaces an `identity` in the options of a single request.

Objects with a class have methods, which run where the object is:

```rust
let total = client
    .call_method("orders.1.add_item", Some(tremula_map! { "sku" => "KB-01" }), None)
    .await?;
```

Attaching a gate, or another component, to objects on all nodes, while they are in use:

```rust
let order = client.plugin_put(std::fs::read("order.wasm")?).await?;
let options = PluginAttachOptions::new().component(order);
client.plugin_attach("orders.*", "order", options.report(true)).await?; // only counts what it would refuse
client.gate_check(None, None).await?; // what it would refuse of what is there already
let enforce = PluginAttachOptions::new().report(false);
client.plugin_attach("orders.*", "order", enforce).await?; // an error if there is any of that
client.plugin_roll_back("orders.*", "order", false).await?;
```

`plugin_detach`, `plugin_list` and `plugin_prune` do the rest. Going back is never repeated automatically, because doing it twice would undo it: after an error that leaves the outcome open, look at `plugin_list`. The same is true of everything that changes plugins in a pipeline of a `ClusterClient`. All of these go to the same node, but the server may still work on several at a time, so wait for one change before the next.

What the server refuses is a `TremulaError` with a `code()`, such as `DENIED`, `REFUSED` or `INVALIDDATA`.

## Running Tests

```bash
cargo test
```

Live integration tests automatically run against `TREMULA_BIN` (defaulting to `../tremula/bin/tremula` if present, or skipped cleanly when unavailable). Those for gates and plugins (`tests/gates.rs`) only run if `TREMULA_BIN` is set.

## License

MIT — see [LICENSE](LICENSE).
