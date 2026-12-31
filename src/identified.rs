//! Clients that do something on behalf of somebody who uses the application.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::client::Client;
use crate::cluster::ClusterClient;
use crate::error::{Result, TremulaError};
use crate::frame::Request;
use crate::operations::plain_request;
use crate::subscription::Subscription;
use crate::value::{Map, Value};

/// Somebody who uses the application. Never null, because that would be the application itself.
#[derive(Clone)]
pub(crate) struct Identity(Arc<Value>);

impl Identity {
    pub(crate) fn new(value: Value) -> Result<Self> {
        if value.is_null() {
            return Err(TremulaError::Protocol(
                "an identity can't be null: without one, a request is from the application itself"
                    .into(),
            ));
        }
        Ok(Self(Arc::new(value)))
    }

    /// The request on behalf of this user, whatever its options say.
    fn on(&self, mut request: Request) -> Request {
        let identity = Value::clone(&self.0);
        let opts = request.opts.get_or_insert_with(Map::new);
        opts.insert("identity".into(), identity);
        request
    }

    fn on_each(&self, requests: &[Request]) -> Vec<Request> {
        requests.iter().map(|r| self.on(r.clone())).collect()
    }
}

/// What [`Client::with_identity`] returns: the same connection, but all requests have the identity.
///
/// It isn't a [`Client`], so that nothing can be used by mistake that wouldn't add that, and nobody closes the
/// connection of the others.
#[derive(Clone)]
pub struct IdentifiedClient {
    client: Client,
    identity: Identity,
}

/// What [`ClusterClient::with_identity`] returns. See [`IdentifiedClient`].
#[derive(Clone)]
pub struct IdentifiedClusterClient {
    client: ClusterClient,
    identity: Identity,
}

// Without the identity, which may be nobody else's business.
impl fmt::Debug for IdentifiedClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("IdentifiedClient")
            .field(&self.client)
            .finish()
    }
}

impl fmt::Debug for IdentifiedClusterClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("IdentifiedClusterClient")
            .field(&self.client)
            .finish()
    }
}

impl IdentifiedClient {
    pub(crate) fn new(client: Client, identity: Identity) -> Self {
        Self { client, identity }
    }

    pub(crate) async fn send(&self, request: Request) -> Result<Value> {
        self.client.send(self.identity.on(request)).await
    }

    pub(crate) async fn subscribe(
        &self,
        request: Request,
        buffer_size: usize,
    ) -> Result<Subscription> {
        self.client
            .subscribe(self.identity.on(request), buffer_size)
            .await
    }

    /// See [`Client::hello`]. This has no token, because that would be for everybody who shares the connection.
    pub async fn hello(&self) -> Result<Map> {
        self.send(Request::new("hello")).await?.into_map()
    }

    /// See [`Client::call_request`].
    pub async fn call_request(&self, request: &Request) -> Result<Value> {
        self.send(request.clone()).await
    }

    /// See [`Client::call_request_with_flags`].
    pub async fn call_request_with_flags(
        &self,
        request: &Request,
        forwarded: bool,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        let request = self.identity.on(request.clone());
        self.client
            .call_request_with_flags(&request, forwarded, timeout)
            .await
    }

    /// See [`Client::send_no_reply`].
    pub async fn send_no_reply(
        &self,
        op: &str,
        path: Option<&str>,
        value: Option<Value>,
        opts: Option<Map>,
    ) -> Result<()> {
        let request = self.identity.on(plain_request(op, path, value, opts));
        self.client.send_unanswered(&request).await
    }

    /// See [`Client::pipeline`].
    pub async fn pipeline(&self, requests: &[Request]) -> Result<Vec<Value>> {
        self.client.pipeline(&self.identity.on_each(requests)).await
    }

    /// See [`Client::unsubscribe`].
    pub async fn unsubscribe(&self, sub: &mut Subscription) -> Result<bool> {
        self.client.unsubscribe(sub).await
    }
}

impl IdentifiedClusterClient {
    pub(crate) fn new(client: ClusterClient, identity: Identity) -> Self {
        Self { client, identity }
    }

    pub(crate) async fn send(&self, request: Request) -> Result<Value> {
        self.client.send(self.identity.on(request)).await
    }

    /// See [`ClusterClient::hello`].
    pub async fn hello(&self) -> Result<Map> {
        self.send(Request::new("hello")).await?.into_map()
    }

    /// See [`ClusterClient::call_request`].
    pub async fn call_request(&self, request: &Request) -> Result<Value> {
        self.send(request.clone()).await
    }

    /// See [`ClusterClient::pipeline`].
    pub async fn pipeline(&self, requests: &[Request]) -> Result<Vec<Value>> {
        self.client.pipeline(&self.identity.on_each(requests)).await
    }
}
