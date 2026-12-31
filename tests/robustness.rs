//! What happens if callers give up, or things end in the middle.

mod support;

use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;

use support::{topology, FakeServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tremula::{cbor::encode_value, tremula_map, Client, ClusterClient, Frame};
use tremula::{FrameFlags, FrameType, Request, TremulaError, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refresh_that_is_given_up_holds_up_nobody() {
    let port = Arc::new(AtomicU16::new(0));
    let silent = Arc::new(AtomicBool::new(false));
    let server = FakeServer::new({
        let (port, silent) = (Arc::clone(&port), Arc::clone(&silent));
        move |request| match request.op.as_str() {
            _ if silent.load(Ordering::SeqCst) => None,
            "cluster.topology" => Some(topology(&[port.load(Ordering::SeqCst)])),
            // Late enough for the client to look for another node.
            "get" => {
                std::thread::sleep(Duration::from_millis(100));
                Some(Value::Int(1))
            }
            _ => Some(Value::Bool(true)),
        }
    });
    port.store(server.listen().await, Ordering::SeqCst);
    let seed = ("127.0.0.1".to_owned(), port.load(Ordering::SeqCst));
    let cluster = ClusterClient::connect(vec![seed]).await.unwrap();

    silent.store(true, Ordering::SeqCst);
    let given_up = tokio::time::timeout(Duration::from_millis(200), cluster.get("a")).await;
    assert!(given_up.is_err());
    silent.store(false, Ordering::SeqCst);

    let value = tokio::time::timeout(Duration::from_secs(3), cluster.get("a")).await;
    assert_eq!(value.expect("must not hang").unwrap(), Value::Int(1));
}

#[tokio::test]
async fn nothing_follows_a_frame_that_is_cut_off() {
    // Nobody reads the other end at first, so that the large request gets stuck.
    let (here, mut there) = tokio::io::duplex(1024);
    let client = Client::from_stream(here, None);
    let large = {
        let client = client.clone();
        tokio::spawn(async move { client.set("a", "x".repeat(10_000)).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;

    // All kinds of requests that wait for their turn behind it.
    let ping = Request::new("SECOND");
    let mut waiting = tokio::task::JoinSet::new();
    for kind in 0..4 {
        let (client, ping) = (client.clone(), ping.clone());
        waiting.spawn(async move {
            match kind {
                0 => client.call_request(&ping).await.map(drop),
                1 => client.pipeline(&[ping.clone(), ping]).await.map(drop),
                2 => client.send_no_reply("SECOND", None, None, None).await,
                _ => client.watch("SECOND").await.map(drop),
            }
        });
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    large.abort();

    let mut arrived = Vec::new();
    let read = there.read_to_end(&mut arrived);
    tokio::time::timeout(Duration::from_secs(2), read)
        .await
        .expect("must be closed")
        .unwrap();
    assert_eq!(arrived.len(), 1024);
    assert!(!arrived.windows(6).any(|bytes| bytes == b"SECOND"));
    while let Some(outcome) = waiting.join_next().await {
        assert!(matches!(outcome.unwrap(), Err(TremulaError::Closed(_))));
    }
    assert!(client.is_closed());
}

#[tokio::test]
async fn closing_ends_the_stream_whoever_else_has_the_client() {
    let (here, mut there) = tokio::io::duplex(1024);
    let client = Client::from_stream(here, None);
    let _other = client.clone();
    client.close();
    let read = tokio::time::timeout(Duration::from_secs(2), there.read(&mut [0; 8])).await;
    assert_eq!(read.expect("must be closed").unwrap(), 0);
}

#[tokio::test]
async fn an_ended_subscription_ends_no_other_one_with_its_id() {
    let (here, mut there) = tokio::io::duplex(1 << 20);
    let client = Client::from_stream(here, None);
    let server = tokio::spawn(async move {
        let mut unsubscribed = 0;
        let mut first = true;
        while let Ok(frame) = Frame::read_async(&mut there).await {
            let request = Request::decode_cbor(&frame.payload).unwrap();
            unsubscribed += usize::from(request.op == "unsubscribe");
            let mut frames = vec![(FrameType::Response, FrameFlags::NONE, Value::Bool(true))];
            if request.op == "watch" && std::mem::take(&mut first) {
                let event = Value::Map(tremula_map! { "event" => "closed" });
                frames.push((FrameType::Push, FrameFlags::END_OF_STREAM, event));
            }
            for (kind, flags, value) in frames {
                let frame = Frame::new(kind, flags, frame.id, encode_value(&value));
                there.write_all(&frame.encode().unwrap()).await.unwrap();
            }
        }
        unsubscribed
    });
    let mut ended = client.watch("a").await.unwrap();
    assert!(ended.recv().await.is_some());
    assert!(ended.recv().await.is_none());
    // Goes through all ids until the next one is the same again.
    let pings = vec![Request::new("ping"); 65_534 / 14];
    for _ in 0..14 {
        client.pipeline(&pings).await.unwrap();
    }
    let mut other = client.watch("b").await.unwrap();
    assert_eq!(other.id(), ended.id());
    assert!(!client.unsubscribe(&mut ended).await.unwrap());
    assert!(client.unsubscribe(&mut other).await.unwrap());
    client.close();
    assert_eq!(server.await.unwrap(), 1);
}

/// Sends pings until the next id is the same as in the beginning.
async fn use_all_ids(client: &Client) {
    let pings = vec![Request::new("ping"); 13_107];
    for _ in 0..5 {
        for reply in client.pipeline(&pings).await.unwrap() {
            assert_eq!(reply, "pong".into());
        }
    }
}

#[tokio::test]
async fn a_late_reply_reaches_nobody_else() {
    let (here, there) = tokio::io::duplex(1 << 20);
    let client = Client::from_stream(here, None);
    // Keeps the replies to `get` and `watch` back, and answers everything else.
    tokio::spawn(async move {
        let (mut reader, mut writer) = tokio::io::split(there);
        let mut late = std::collections::HashMap::new();
        while let Ok(frame) = Frame::read_async(&mut reader).await {
            let request = Request::decode_cbor(&frame.payload).unwrap();
            let is_late = matches!(request.op.as_str(), "get" | "watch");
            let text = if is_late { "late" } else { "pong" };
            let payload = encode_value(&text.into());
            let reply = Frame::new(FrameType::Response, FrameFlags::NONE, frame.id, payload);
            let bytes = reply.encode().unwrap();
            if is_late {
                late.insert(frame.id, bytes);
                continue;
            }
            // If somebody has this id again, that is what they get.
            if let Some(bytes) = late.remove(&frame.id) {
                writer.write_all(&bytes).await.unwrap();
            }
            if request.op == "release" {
                for (_, bytes) in late.drain() {
                    writer.write_all(&bytes).await.unwrap();
                }
            }
            writer.write_all(&bytes).await.unwrap();
        }
    });
    let get = Request::new("get").with_path("a");
    let short = Duration::from_millis(20);
    let timed_out = client
        .call_request_with_flags(&get, false, Some(short))
        .await;
    assert!(matches!(timed_out, Err(TremulaError::Timeout)));
    assert!(tokio::time::timeout(short, client.get("a")).await.is_err());
    assert!(tokio::time::timeout(short, client.watch("a"))
        .await
        .is_err());
    let gets = [get.clone(), get];
    assert!(tokio::time::timeout(short, client.pipeline(&gets))
        .await
        .is_err());

    use_all_ids(&client).await;
    client.call("release", None, None, None).await.unwrap();
    use_all_ids(&client).await;
}

#[tokio::test]
async fn ids_are_free_again_if_nothing_was_sent() {
    let (here, mut there) = tokio::io::duplex(1024);
    let client = Client::from_stream(here, None);
    let large = {
        let client = client.clone();
        tokio::spawn(async move { client.set("a", "x".repeat(10_000)).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    // They wait for their turn, and so are never sent.
    let short = Duration::from_millis(1);
    let pings = vec![Request::new("ping"); 16_000];
    for _ in 0..5 {
        let given_up = tokio::time::timeout(short, client.pipeline(&pings)).await;
        assert!(given_up.is_err());
        assert!(tokio::time::timeout(short, client.watch("a"))
            .await
            .is_err());
    }
    let server = FakeServer::new(|_| Some("pong".into()));
    let answering = server.clone();
    tokio::spawn(async move { answering.serve(&mut there).await });
    large.await.unwrap().unwrap_err();
    assert_eq!(client.ping(None).await.unwrap(), "pong".into());
    assert_eq!(server.take().len(), 2);
}
