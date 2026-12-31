use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::value::Value;

/// A live push subscription opened by `watch`, `stream_follow`, or `live_query`.
///
/// The channel closes when the subscription ends (via `unsubscribe`, server `END_OF_STREAM`,
/// connection close, or client-side buffer lag).
#[derive(Debug)]
pub struct Subscription {
    id: u16,
    path: String,
    ack: Value,
    rx: mpsc::Receiver<Value>,
    lagged: Arc<AtomicBool>,
}

impl Subscription {
    pub(crate) fn new(
        id: u16,
        path: String,
        ack: Value,
        rx: mpsc::Receiver<Value>,
        lagged: Arc<AtomicBool>,
    ) -> Self {
        Self {
            id,
            path,
            ack,
            rx,
            lagged,
        }
    }

    /// Returns the wire subscription ID (matching the opening request's frame ID).
    pub fn id(&self) -> u16 {
        self.id
    }

    /// Returns the subscribed path or query expression.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the server's initial acknowledgment payload (typically `{"path": ...}`).
    pub fn ack(&self) -> &Value {
        &self.ack
    }

    /// Returns true if the subscription was terminated because events arrived faster
    /// than the local buffer was drained.
    pub fn is_lagged(&self) -> bool {
        self.lagged.load(Ordering::Acquire)
    }

    /// Returns true if the underlying event channel has been closed and drained.
    pub fn is_closed(&self) -> bool {
        self.rx.is_closed()
    }

    /// Waits for the next push event, returning `None` once the subscription has ended.
    pub async fn recv(&mut self) -> Option<Value> {
        self.rx.recv().await
    }

    /// Attempts to receive the next push event without blocking.
    pub fn try_recv(&mut self) -> std::result::Result<Value, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    /// Waits up to `timeout` for the next push event.
    ///
    /// Returns `None` on timeout or if the subscription has closed.
    pub async fn recv_timeout(&mut self, timeout: Duration) -> Option<Value> {
        tokio::time::timeout(timeout, self.rx.recv())
            .await
            .ok()
            .flatten()
    }

    /// Whether this is the subscription that has this flag.
    pub(crate) fn has_flag(&self, flag: &Arc<AtomicBool>) -> bool {
        Arc::ptr_eq(&self.lagged, flag)
    }

    /// Closes the local receiving end of the subscription channel.
    pub(crate) fn close_local(&mut self) {
        self.rx.close();
    }
}
