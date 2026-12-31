//! Real servers, and one that answers what a test says and remembers what it was asked.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tremula::{cbor::encode_value, tremula_map, Frame, FrameFlags, FrameType, Request, Value};

type Answers = dyn Fn(&Request) -> Option<Value> + Send + Sync;

#[derive(Clone)]
pub struct FakeServer {
    answers: Arc<Answers>,
    seen: Arc<Mutex<Vec<Request>>>,
}

impl FakeServer {
    /// `answers` returns nothing if there is to be no reply. An error is a map with a `code`.
    pub fn new(answers: impl Fn(&Request) -> Option<Value> + Send + Sync + 'static) -> Self {
        Self {
            answers: Arc::new(answers),
            seen: Arc::default(),
        }
    }

    /// What has arrived since the last time.
    pub fn take(&self) -> Vec<Request> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }

    pub async fn serve(&self, mut stream: impl AsyncRead + AsyncWrite + Unpin) {
        while let Ok(frame) = Frame::read_async(&mut stream).await {
            let request = Request::decode_cbor(&frame.payload).unwrap();
            self.seen.lock().unwrap().push(request.clone());
            if frame.id == 0 {
                continue;
            }
            if let Some(answer) = (self.answers)(&request) {
                let is_error = answer.as_map().is_some_and(|map| map.contains_key("code"));
                let kind = if is_error {
                    FrameType::Error
                } else {
                    FrameType::Response
                };
                let reply = Frame::new(kind, FrameFlags::NONE, frame.id, encode_value(&answer));
                if stream.write_all(&reply.encode().unwrap()).await.is_err() {
                    return;
                }
            }
        }
    }

    /// Accepts connections, and returns the port.
    pub async fn listen(&self) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = self.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let server = server.clone();
                tokio::spawn(async move { server.serve(stream).await });
            }
        });
        port
    }
}

/// Every `n`th slot belongs to the `n`th node.
pub fn topology(ports: &[u16]) -> Value {
    let nodes = ports.iter().enumerate().map(|(i, port)| {
        let node = tremula_map! { "name" => format!("n{i}"), "host" => "127.0.0.1", "port" => i64::from(*port) };
        (format!("n{i}"), Value::Map(node))
    });
    let slots = (0..256).map(|slot| {
        let primary = format!("n{}", slot % ports.len());
        let copies = Value::Array(vec![]);
        Value::Map(tremula_map! { "primary" => primary, "term" => 1, "in_sync" => copies })
    });
    let rules = Value::Map(tremula_map! {});
    Value::Map(tremula_map! {
        "epoch" => 1, "slot_count" => 256, "default_depth" => 1, "rules" => rules,
        "nodes" => Value::Map(nodes.collect()), "slots" => Value::Array(slots.collect()),
    })
}

/// Held while looking for ports and while starting servers. On macOS, a process that starts in between can inherit the
/// socket of the search, and then keeps the port.
static STARTING: Mutex<()> = Mutex::new(());

/// Free ports outside of the range from which the system takes those of outgoing connections, so that no other test gets
/// them before the server does.
pub fn allocate_ports(count: usize) -> Vec<u16> {
    let _guard = STARTING.lock().unwrap();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let start = u64::from(std::process::id()) * 97;
    let ports = std::iter::repeat_with(|| {
        let offset = NEXT.fetch_add(1, Ordering::Relaxed);
        10_000 + ((start + offset) % 20_000) as u16
    });
    let is_free = |port: &u16| std::net::TcpListener::bind(("127.0.0.1", *port)).is_ok();
    ports.filter(is_free).take(count).collect()
}

pub struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    pub fn spawn(bin: &Path, args: &[String]) -> Self {
        let _guard = STARTING.lock().unwrap();
        let child = Command::new(bin)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {}: {e}", bin.display()));
        Self { child }
    }

    pub fn kill_now(&mut self) {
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

pub struct TempDirGuard {
    pub path: PathBuf,
}

impl TempDirGuard {
    pub fn new(prefix: &str) -> Self {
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
