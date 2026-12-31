//! Official async Rust client SDK for [Tremula](https://github.com/stephenbelanger/tremula).
//!
//! Provides both a multiplexed single-node [`Client`] (TCP, TLS, and Unix sockets) and a
//! topology-aware [`ClusterClient`] with FNV-1a slot routing, read-your-writes stickiness,
//! per-slot idempotent `write_id` retries, and multi-slot pipelining.

pub mod cbor;
pub mod client;
pub mod cluster;
pub mod error;
pub mod frame;
pub mod identified;
mod operations;
pub mod router;
#[cfg(feature = "serde")]
pub mod serde_impl;
pub mod subscription;
pub mod value;

pub use client::{
    BatchGuard, Client, ClientConfig, ExpireOptions, MergeOptions, PluginAttachOptions, SetOptions,
    StreamAddOptions, TlsConfig, TsAddOptions, DEFAULT_PORT, DEFAULT_SUBSCRIPTION_BUFFER,
    MAX_PIPELINE_BATCH,
};
pub use cluster::{
    is_write_op, ClusterClient, ClusterConfig, NodeInfo, WriteId, WriteIdTracker,
    READ_YOUR_WRITES_MS,
};
pub use error::{Result, TremulaError};
pub use frame::{
    Frame, FrameFlags, FrameType, Request, RequestPath, CONNECTION_ID, HEADER_LEN, MAX_FRAME_LEN,
    PROTOCOL_VERSION,
};
pub use identified::{IdentifiedClient, IdentifiedClusterClient};
pub use router::{
    extract_leading_keys, fnv1a_64_segments, RouteResult, ShardRouter, DEFAULT_SLOTS,
};
#[cfg(feature = "serde")]
pub use serde_impl::{from_value, to_value};
pub use subscription::Subscription;
pub use value::{Map, Value};
