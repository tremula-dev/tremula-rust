//! What clients can do, written once for all of them.
//!
//! A macro rather than a trait, so that nobody has to import anything to use them. The only way for an operation to
//! send something is `send` of the client, which adds the identity if there is one.

use crate::client::{
    BatchGuard, Client, ExpireOptions, MergeOptions, PluginAttachOptions, SetOptions,
    StreamAddOptions, TsAddOptions, DEFAULT_SUBSCRIPTION_BUFFER,
};
use crate::cluster::ClusterClient;
use crate::error::Result;
use crate::frame::Request;
use crate::identified::{IdentifiedClient, IdentifiedClusterClient};
use crate::subscription::Subscription;
use crate::value::{Map, Value};

/// Operations of all clients. They need `send(&self, Request) -> Result<Value>`.
macro_rules! operations {
    ($client:ident) => {
        impl $client {
            /// Sends a command request with optional text path, value, and options map.
            pub async fn call(
                &self,
                op: &str,
                path: Option<&str>,
                value: Option<Value>,
                opts: Option<Map>,
            ) -> Result<Value> {
                self.send(plain_request(op, path, value, opts)).await
            }

            // --- Connection & Server Admin ---

            pub async fn ping(&self, msg: Option<&str>) -> Result<Value> {
                self.send(Request::new("ping").with_value(msg)).await
            }

            pub async fn info(&self) -> Result<Map> {
                self.send(Request::new("info")).await?.into_map()
            }

            pub async fn metrics(&self) -> Result<Map> {
                self.send(Request::new("metrics")).await?.into_map()
            }

            pub async fn dbsize(&self) -> Result<i64> {
                self.send(Request::new("dbsize")).await?.into_i64()
            }

            pub async fn flush(&self) -> Result<bool> {
                self.flush_with_consistency(None).await
            }

            /// Like [`flush`](Self::flush), with an explicit consistency level.
            pub async fn flush_with_consistency(&self, consistency: Option<&str>) -> Result<bool> {
                self.send(Request::new("flush").with_opt("consistency", consistency))
                    .await?
                    .into_bool()
            }

            pub async fn save(&self, all: bool) -> Result<i64> {
                self.send(Request::new("save").with_opt("all", all.then_some(true)))
                    .await?
                    .into_i64()
            }

            pub async fn memory_usage(&self, path: &str) -> Result<Option<i64>> {
                optional(
                    self.send(Request::new("memory.usage").with_path(path))
                        .await?,
                    Value::into_i64,
                )
            }

            pub async fn memory_stats(&self) -> Result<Map> {
                self.send(Request::new("memory.stats")).await?.into_map()
            }

            pub async fn memory_top(&self, limit: i64) -> Result<Vec<Value>> {
                self.send(Request::new("memory.top").with_opt("limit", limit))
                    .await?
                    .into_array()
            }

            pub async fn shard_set_depth(&self, path: &str, depth: usize) -> Result<bool> {
                self.send(
                    Request::new("shard.set_depth")
                        .with_path(path)
                        .with_value(depth as i64),
                )
                .await?
                .into_bool()
            }

            pub async fn shard_del_depth(&self, path: &str) -> Result<bool> {
                self.send(Request::new("shard.del_depth").with_path(path))
                    .await?
                    .into_bool()
            }

            pub async fn shard_rules(&self) -> Result<Map> {
                self.send(Request::new("shard.rules")).await?.into_map()
            }

            pub async fn shard_route(&self, path: &str) -> Result<Map> {
                self.send(Request::new("shard.route").with_path(path))
                    .await?
                    .into_map()
            }

            pub async fn shard_stats(&self) -> Result<Vec<Value>> {
                self.send(Request::new("shard.stats")).await?.into_array()
            }

            pub async fn cluster_topology(&self) -> Result<Map> {
                self.send(Request::new("cluster.topology"))
                    .await?
                    .into_map()
            }

            pub async fn cluster_drain(&self, node: Option<&str>) -> Result<Map> {
                self.send(Request::new("cluster.drain").with_value(node))
                    .await?
                    .into_map()
            }

            pub async fn cluster_upgrade(&self) -> Result<Map> {
                self.send(Request::new("cluster.upgrade")).await?.into_map()
            }

            // --- Tree Operations ---

            pub async fn get(&self, path: &str) -> Result<Value> {
                self.get_with_consistency(path, None).await
            }

            /// Like [`get`](Self::get), with an explicit consistency level.
            pub async fn get_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<Value> {
                self.send(
                    Request::new("get")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await
            }

            pub async fn get_meta(&self, path: &str) -> Result<Option<Map>> {
                self.get_meta_with_consistency(path, None).await
            }

            /// Like [`get_meta`](Self::get_meta), with an explicit consistency level.
            pub async fn get_meta_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<Option<Map>> {
                optional(
                    self.send(
                        Request::new("get_meta")
                            .with_path(path)
                            .with_opt("consistency", consistency),
                    )
                    .await?,
                    Value::into_map,
                )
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

            /// Like [`del`](Self::del), with an explicit consistency level.
            pub async fn del_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("del")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn exists(&self, path: &str) -> Result<bool> {
                self.exists_with_consistency(path, None).await
            }

            /// Like [`exists`](Self::exists), with an explicit consistency level.
            pub async fn exists_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("exists")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn node_type(&self, path: &str) -> Result<String> {
                self.node_type_with_consistency(path, None).await
            }

            /// Like [`node_type`](Self::node_type), with an explicit consistency level.
            pub async fn node_type_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<String> {
                self.send(
                    Request::new("type")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_string()
            }

            pub async fn children(&self, path: Option<&str>) -> Result<Vec<String>> {
                self.children_with_consistency(path, None).await
            }

            /// Like [`children`](Self::children), with an explicit consistency level.
            pub async fn children_with_consistency(
                &self,
                path: Option<&str>,
                consistency: Option<&str>,
            ) -> Result<Vec<String>> {
                let mut request = Request::new("children").with_opt("consistency", consistency);
                request.path = path.map(Into::into);
                strings(self.send(request).await?)
            }

            pub async fn incr(&self, path: &str, delta: i64) -> Result<i64> {
                self.incr_with_consistency(path, delta, None).await
            }

            /// Like [`incr`](Self::incr), with an explicit consistency level.
            pub async fn incr_with_consistency(
                &self,
                path: &str,
                delta: i64,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("incr")
                        .with_path(path)
                        .with_value((delta != 1).then_some(delta))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn decr(&self, path: &str, delta: i64) -> Result<i64> {
                self.decr_with_consistency(path, delta, None).await
            }

            /// Like [`decr`](Self::decr), with an explicit consistency level.
            pub async fn decr_with_consistency(
                &self,
                path: &str,
                delta: i64,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("decr")
                        .with_path(path)
                        .with_value((delta != 1).then_some(delta))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn incr_float(&self, path: &str, delta: f64) -> Result<f64> {
                self.incr_float_with_consistency(path, delta, None).await
            }

            /// Like [`incr_float`](Self::incr_float), with an explicit consistency level.
            pub async fn incr_float_with_consistency(
                &self,
                path: &str,
                delta: f64,
                consistency: Option<&str>,
            ) -> Result<f64> {
                self.send(
                    Request::new("incr_float")
                        .with_path(path)
                        .with_value(delta)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_f64()
            }

            pub async fn toggle(&self, path: &str) -> Result<bool> {
                self.toggle_with_consistency(path, None).await
            }

            /// Like [`toggle`](Self::toggle), with an explicit consistency level.
            pub async fn toggle_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("toggle")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn expire(&self, path: &str, opts: ExpireOptions) -> Result<bool> {
                self.call("expire", Some(path), None, opts.into_map())
                    .await?
                    .into_bool()
            }

            pub async fn persist(&self, path: &str) -> Result<bool> {
                self.persist_with_consistency(path, None).await
            }

            /// Like [`persist`](Self::persist), with an explicit consistency level.
            pub async fn persist_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("persist")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn touch(&self, path: &str) -> Result<bool> {
                self.touch_with_consistency(path, None).await
            }

            /// Like [`touch`](Self::touch), with an explicit consistency level.
            pub async fn touch_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("touch")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn pttl(&self, path: &str) -> Result<i64> {
                self.pttl_with_consistency(path, None).await
            }

            /// Like [`pttl`](Self::pttl), with an explicit consistency level.
            pub async fn pttl_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("pttl")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn ttl(&self, path: &str) -> Result<i64> {
                self.ttl_with_consistency(path, None).await
            }

            /// Like [`ttl`](Self::ttl), with an explicit consistency level.
            pub async fn ttl_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                let ms = self.pttl_with_consistency(path, consistency).await?;
                Ok(if ms < 0 { ms } else { (ms + 500) / 1000 })
            }

            pub async fn batch(
                &self,
                ops: &[Request],
                guards: &[BatchGuard],
                path: Option<&str>,
                consistency: Option<&str>,
            ) -> Result<Map> {
                let ops: Vec<Value> = ops.iter().map(Request::to_value).collect();
                let guards: Vec<Value> = guards.iter().map(BatchGuard::to_value).collect();
                let mut request = Request::new("batch")
                    .with_value(ops)
                    .with_opt("guards", (!guards.is_empty()).then_some(guards))
                    .with_opt("consistency", consistency);
                request.path = path.map(Into::into);
                self.send(request).await?.into_map()
            }

            // --- Leases ---

            pub async fn lease_acquire(&self, path: &str, ttl_ms: i64, owner: &str) -> Result<Map> {
                self.lease_acquire_with_consistency(path, ttl_ms, owner, None)
                    .await
            }

            /// Like [`lease_acquire`](Self::lease_acquire), with an explicit consistency level.
            pub async fn lease_acquire_with_consistency(
                &self,
                path: &str,
                ttl_ms: i64,
                owner: &str,
                consistency: Option<&str>,
            ) -> Result<Map> {
                self.send(
                    Request::new("lease.acquire")
                        .with_path(path)
                        .with_value(owner)
                        .with_opt("ttl_ms", ttl_ms)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_map()
            }

            pub async fn lease_renew(&self, path: &str, fence: i64, ttl_ms: i64) -> Result<Map> {
                self.lease_renew_with_consistency(path, fence, ttl_ms, None)
                    .await
            }

            /// Like [`lease_renew`](Self::lease_renew), with an explicit consistency level.
            pub async fn lease_renew_with_consistency(
                &self,
                path: &str,
                fence: i64,
                ttl_ms: i64,
                consistency: Option<&str>,
            ) -> Result<Map> {
                self.send(
                    Request::new("lease.renew")
                        .with_path(path)
                        .with_value(fence)
                        .with_opt("ttl_ms", ttl_ms)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_map()
            }

            pub async fn lease_release(&self, path: &str, fence: i64) -> Result<bool> {
                self.lease_release_with_consistency(path, fence, None).await
            }

            /// Like [`lease_release`](Self::lease_release), with an explicit consistency level.
            pub async fn lease_release_with_consistency(
                &self,
                path: &str,
                fence: i64,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("lease.release")
                        .with_path(path)
                        .with_value(fence)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            // --- Lists ---

            pub async fn list_push(
                &self,
                path: &str,
                values: Vec<Value>,
                left: bool,
            ) -> Result<i64> {
                self.list_push_with_consistency(path, values, left, None)
                    .await
            }

            /// Like [`list_push`](Self::list_push), with an explicit consistency level.
            pub async fn list_push_with_consistency(
                &self,
                path: &str,
                values: Vec<Value>,
                left: bool,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("list.push")
                        .with_path(path)
                        .with_value(values)
                        .with_opt("left", left.then_some(true))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn list_pop(&self, path: &str, left: bool) -> Result<Value> {
                self.list_pop_with_consistency(path, left, None).await
            }

            /// Like [`list_pop`](Self::list_pop), with an explicit consistency level.
            pub async fn list_pop_with_consistency(
                &self,
                path: &str,
                left: bool,
                consistency: Option<&str>,
            ) -> Result<Value> {
                self.send(
                    Request::new("list.pop")
                        .with_path(path)
                        .with_opt("left", left.then_some(true))
                        .with_opt("consistency", consistency),
                )
                .await
            }

            pub async fn list_range(
                &self,
                path: &str,
                start: i64,
                stop: i64,
            ) -> Result<Vec<Value>> {
                self.list_range_with_consistency(path, start, stop, None)
                    .await
            }

            /// Like [`list_range`](Self::list_range), with an explicit consistency level.
            pub async fn list_range_with_consistency(
                &self,
                path: &str,
                start: i64,
                stop: i64,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("list.range")
                        .with_path(path)
                        .with_opt("start", start)
                        .with_opt("stop", stop)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn list_len(&self, path: &str) -> Result<i64> {
                self.list_len_with_consistency(path, None).await
            }

            /// Like [`list_len`](Self::list_len), with an explicit consistency level.
            pub async fn list_len_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("list.len")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            // --- Sets ---

            pub async fn set_add(&self, path: &str, members: Vec<Value>) -> Result<i64> {
                self.set_add_with_consistency(path, members, None).await
            }

            /// Like [`set_add`](Self::set_add), with an explicit consistency level.
            pub async fn set_add_with_consistency(
                &self,
                path: &str,
                members: Vec<Value>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("set.add")
                        .with_path(path)
                        .with_value(members)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn set_rem(&self, path: &str, members: Vec<Value>) -> Result<i64> {
                self.set_rem_with_consistency(path, members, None).await
            }

            /// Like [`set_rem`](Self::set_rem), with an explicit consistency level.
            pub async fn set_rem_with_consistency(
                &self,
                path: &str,
                members: Vec<Value>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("set.rem")
                        .with_path(path)
                        .with_value(members)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn set_members(&self, path: &str) -> Result<Vec<Value>> {
                self.set_members_with_consistency(path, None).await
            }

            /// Like [`set_members`](Self::set_members), with an explicit consistency level.
            pub async fn set_members_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("set.members")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_set()
            }

            pub async fn set_is_member(
                &self,
                path: &str,
                member: impl Into<Value>,
            ) -> Result<bool> {
                self.set_is_member_with_consistency(path, member, None)
                    .await
            }

            /// Like [`set_is_member`](Self::set_is_member), with an explicit consistency level.
            pub async fn set_is_member_with_consistency(
                &self,
                path: &str,
                member: impl Into<Value>,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("set.is_member")
                        .with_path(path)
                        .with_value(member)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn set_card(&self, path: &str) -> Result<i64> {
                self.set_card_with_consistency(path, None).await
            }

            /// Like [`set_card`](Self::set_card), with an explicit consistency level.
            pub async fn set_card_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("set.card")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            // --- Sorted Sets ---

            pub async fn zset_add(&self, path: &str, entries: Vec<(Value, f64)>) -> Result<i64> {
                self.zset_add_with_consistency(path, entries, None).await
            }

            /// Like [`zset_add`](Self::zset_add), with an explicit consistency level.
            pub async fn zset_add_with_consistency(
                &self,
                path: &str,
                entries: Vec<(Value, f64)>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("zset.add")
                        .with_path(path)
                        .with_value(pairs(entries))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn zset_rem(&self, path: &str, members: Vec<Value>) -> Result<i64> {
                self.zset_rem_with_consistency(path, members, None).await
            }

            /// Like [`zset_rem`](Self::zset_rem), with an explicit consistency level.
            pub async fn zset_rem_with_consistency(
                &self,
                path: &str,
                members: Vec<Value>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("zset.rem")
                        .with_path(path)
                        .with_value(members)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn zset_score(
                &self,
                path: &str,
                member: impl Into<Value>,
            ) -> Result<Option<f64>> {
                self.zset_score_with_consistency(path, member, None).await
            }

            /// Like [`zset_score`](Self::zset_score), with an explicit consistency level.
            pub async fn zset_score_with_consistency(
                &self,
                path: &str,
                member: impl Into<Value>,
                consistency: Option<&str>,
            ) -> Result<Option<f64>> {
                optional(
                    self.send(
                        Request::new("zset.score")
                            .with_path(path)
                            .with_value(member)
                            .with_opt("consistency", consistency),
                    )
                    .await?,
                    Value::into_f64,
                )
            }

            pub async fn zset_rank(
                &self,
                path: &str,
                member: impl Into<Value>,
                reverse: bool,
            ) -> Result<Option<i64>> {
                self.zset_rank_with_consistency(path, member, reverse, None)
                    .await
            }

            /// Like [`zset_rank`](Self::zset_rank), with an explicit consistency level.
            pub async fn zset_rank_with_consistency(
                &self,
                path: &str,
                member: impl Into<Value>,
                reverse: bool,
                consistency: Option<&str>,
            ) -> Result<Option<i64>> {
                optional(
                    self.send(
                        Request::new("zset.rank")
                            .with_path(path)
                            .with_value(member)
                            .with_opt("reverse", reverse)
                            .with_opt("consistency", consistency),
                    )
                    .await?,
                    Value::into_i64,
                )
            }

            pub async fn zset_range(
                &self,
                path: &str,
                start: i64,
                stop: i64,
                reverse: bool,
            ) -> Result<Vec<Value>> {
                self.zset_range_with_consistency(path, start, stop, reverse, None)
                    .await
            }

            /// Like [`zset_range`](Self::zset_range), with an explicit consistency level.
            pub async fn zset_range_with_consistency(
                &self,
                path: &str,
                start: i64,
                stop: i64,
                reverse: bool,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("zset.range")
                        .with_path(path)
                        .with_opt("start", start)
                        .with_opt("stop", stop)
                        .with_opt("reverse", reverse)
                        .with_opt("consistency", consistency),
                )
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
                self.zset_range_by_score_with_consistency(path, min, max, limit, reverse, None)
                    .await
            }

            /// Like [`zset_range_by_score`](Self::zset_range_by_score), with an explicit consistency level.
            pub async fn zset_range_by_score_with_consistency(
                &self,
                path: &str,
                min: Option<f64>,
                max: Option<f64>,
                limit: Option<i64>,
                reverse: bool,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("zset.range_by_score")
                        .with_path(path)
                        .with_opt("min", min)
                        .with_opt("max", max)
                        .with_opt("limit", limit)
                        .with_opt("reverse", reverse)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn zset_incr(
                &self,
                path: &str,
                member: impl Into<Value>,
                delta: f64,
            ) -> Result<f64> {
                self.zset_incr_with_consistency(path, member, delta, None)
                    .await
            }

            /// Like [`zset_incr`](Self::zset_incr), with an explicit consistency level.
            pub async fn zset_incr_with_consistency(
                &self,
                path: &str,
                member: impl Into<Value>,
                delta: f64,
                consistency: Option<&str>,
            ) -> Result<f64> {
                self.send(
                    Request::new("zset.incr")
                        .with_path(path)
                        .with_value(member)
                        .with_opt("delta", delta)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_f64()
            }

            pub async fn zset_card(&self, path: &str) -> Result<i64> {
                self.zset_card_with_consistency(path, None).await
            }

            /// Like [`zset_card`](Self::zset_card), with an explicit consistency level.
            pub async fn zset_card_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("zset.card")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn zset_pop_min(&self, path: &str, count: Option<i64>) -> Result<Vec<Value>> {
                self.zset_pop_min_with_consistency(path, count, None).await
            }

            /// Like [`zset_pop_min`](Self::zset_pop_min), with an explicit consistency level.
            pub async fn zset_pop_min_with_consistency(
                &self,
                path: &str,
                count: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("zset.pop_min")
                        .with_path(path)
                        .with_opt("count", count)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn zset_pop_max(&self, path: &str, count: Option<i64>) -> Result<Vec<Value>> {
                self.zset_pop_max_with_consistency(path, count, None).await
            }

            /// Like [`zset_pop_max`](Self::zset_pop_max), with an explicit consistency level.
            pub async fn zset_pop_max_with_consistency(
                &self,
                path: &str,
                count: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("zset.pop_max")
                        .with_path(path)
                        .with_opt("count", count)
                        .with_opt("consistency", consistency),
                )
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
                self.stream_range_with_consistency(path, start, end, count, None)
                    .await
            }

            /// Like [`stream_range`](Self::stream_range), with an explicit consistency level.
            pub async fn stream_range_with_consistency(
                &self,
                path: &str,
                start: &str,
                end: &str,
                count: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("stream.range")
                        .with_path(path)
                        .with_opt("start", start)
                        .with_opt("end", end)
                        .with_opt("count", count)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn stream_len(&self, path: &str) -> Result<i64> {
                self.stream_len_with_consistency(path, None).await
            }

            /// Like [`stream_len`](Self::stream_len), with an explicit consistency level.
            pub async fn stream_len_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("stream.len")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn stream_trim(
                &self,
                path: &str,
                max_len: Option<i64>,
                max_age_ms: Option<i64>,
            ) -> Result<i64> {
                self.stream_trim_with_consistency(path, max_len, max_age_ms, None)
                    .await
            }

            /// Like [`stream_trim`](Self::stream_trim), with an explicit consistency level.
            pub async fn stream_trim_with_consistency(
                &self,
                path: &str,
                max_len: Option<i64>,
                max_age_ms: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("stream.trim")
                        .with_path(path)
                        .with_opt("max_len", max_len)
                        .with_opt("max_age_ms", max_age_ms)
                        .with_opt("consistency", consistency),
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
                self.stream_group_create_with_consistency(path, group, start, mkstream, None)
                    .await
            }

            /// Like [`stream_group_create`](Self::stream_group_create), with an explicit consistency level.
            pub async fn stream_group_create_with_consistency(
                &self,
                path: &str,
                group: &str,
                start: &str,
                mkstream: bool,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("stream.group.create")
                        .with_path(path)
                        .with_opt("group", group)
                        .with_opt("start", start)
                        .with_opt("mkstream", (!mkstream).then_some(false))
                        .with_opt("consistency", consistency),
                )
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
                self.stream_group_read_with_consistency(path, group, consumer, count, None)
                    .await
            }

            /// Like [`stream_group_read`](Self::stream_group_read), with an explicit consistency level.
            pub async fn stream_group_read_with_consistency(
                &self,
                path: &str,
                group: &str,
                consumer: &str,
                count: i64,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("stream.group.read")
                        .with_path(path)
                        .with_opt("group", group)
                        .with_opt("consumer", consumer)
                        .with_opt("count", count)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn stream_group_ack(
                &self,
                path: &str,
                group: &str,
                ids: &[&str],
            ) -> Result<i64> {
                self.stream_group_ack_with_consistency(path, group, ids, None)
                    .await
            }

            /// Like [`stream_group_ack`](Self::stream_group_ack), with an explicit consistency level.
            pub async fn stream_group_ack_with_consistency(
                &self,
                path: &str,
                group: &str,
                ids: &[&str],
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("stream.group.ack")
                        .with_path(path)
                        .with_value(texts(ids))
                        .with_opt("group", group)
                        .with_opt("consistency", consistency),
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
                self.stream_group_pending_with_consistency(path, group, consumer, None)
                    .await
            }

            /// Like [`stream_group_pending`](Self::stream_group_pending), with an explicit consistency level.
            pub async fn stream_group_pending_with_consistency(
                &self,
                path: &str,
                group: &str,
                consumer: Option<&str>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("stream.group.pending")
                        .with_path(path)
                        .with_opt("group", group)
                        .with_opt("consumer", consumer)
                        .with_opt("consistency", consistency),
                )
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
                self.bloom_add_with_consistency(path, items, capacity, error_rate, None)
                    .await
            }

            /// Like [`bloom_add`](Self::bloom_add), with an explicit consistency level.
            pub async fn bloom_add_with_consistency(
                &self,
                path: &str,
                items: Vec<Value>,
                capacity: Option<i64>,
                error_rate: Option<f64>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("bloom.add")
                        .with_path(path)
                        .with_value(items)
                        .with_opt("capacity", capacity)
                        .with_opt("error_rate", error_rate)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn bloom_exists(&self, path: &str, item: impl Into<Value>) -> Result<bool> {
                self.bloom_exists_with_consistency(path, item, None).await
            }

            /// Like [`bloom_exists`](Self::bloom_exists), with an explicit consistency level.
            pub async fn bloom_exists_with_consistency(
                &self,
                path: &str,
                item: impl Into<Value>,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("bloom.exists")
                        .with_path(path)
                        .with_value(item)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn bloom_info(&self, path: &str) -> Result<Option<Map>> {
                self.bloom_info_with_consistency(path, None).await
            }

            /// Like [`bloom_info`](Self::bloom_info), with an explicit consistency level.
            pub async fn bloom_info_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<Option<Map>> {
                optional(
                    self.send(
                        Request::new("bloom.info")
                            .with_path(path)
                            .with_opt("consistency", consistency),
                    )
                    .await?,
                    Value::into_map,
                )
            }

            pub async fn hll_add(&self, path: &str, items: Vec<Value>) -> Result<bool> {
                self.hll_add_with_consistency(path, items, None).await
            }

            /// Like [`hll_add`](Self::hll_add), with an explicit consistency level.
            pub async fn hll_add_with_consistency(
                &self,
                path: &str,
                items: Vec<Value>,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.send(
                    Request::new("hll.add")
                        .with_path(path)
                        .with_value(items)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_bool()
            }

            pub async fn hll_count(&self, path: &str) -> Result<i64> {
                self.hll_count_with_consistency(path, None).await
            }

            /// Like [`hll_count`](Self::hll_count), with an explicit consistency level.
            pub async fn hll_count_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("hll.count")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn hll_merge(&self, path: &str, sources: &[&str]) -> Result<i64> {
                self.hll_merge_with_consistency(path, sources, None).await
            }

            /// Like [`hll_merge`](Self::hll_merge), with an explicit consistency level.
            pub async fn hll_merge_with_consistency(
                &self,
                path: &str,
                sources: &[&str],
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("hll.merge")
                        .with_path(path)
                        .with_opt("sources", texts(sources))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn ts_add(
                &self,
                path: &str,
                value: f64,
                opts: TsAddOptions,
            ) -> Result<Vec<Value>> {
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
                self.ts_range_with_consistency(path, from_ms, to_ms, None)
                    .await
            }

            /// Like [`ts_range`](Self::ts_range), with an explicit consistency level.
            pub async fn ts_range_with_consistency(
                &self,
                path: &str,
                from_ms: Option<i64>,
                to_ms: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("ts.range")
                        .with_path(path)
                        .with_opt("from_ms", from_ms)
                        .with_opt("to_ms", to_ms)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn ts_latest(&self, path: &str) -> Result<Option<Vec<Value>>> {
                self.ts_latest_with_consistency(path, None).await
            }

            /// Like [`ts_latest`](Self::ts_latest), with an explicit consistency level.
            pub async fn ts_latest_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<Option<Vec<Value>>> {
                optional(
                    self.send(
                        Request::new("ts.latest")
                            .with_path(path)
                            .with_opt("consistency", consistency),
                    )
                    .await?,
                    Value::into_array,
                )
            }

            pub async fn ts_aggregate(
                &self,
                path: &str,
                agg: &str,
                bucket_ms: i64,
                from_ms: Option<i64>,
                to_ms: Option<i64>,
            ) -> Result<Vec<Value>> {
                self.ts_aggregate_with_consistency(path, agg, bucket_ms, from_ms, to_ms, None)
                    .await
            }

            /// Like [`ts_aggregate`](Self::ts_aggregate), with an explicit consistency level.
            pub async fn ts_aggregate_with_consistency(
                &self,
                path: &str,
                agg: &str,
                bucket_ms: i64,
                from_ms: Option<i64>,
                to_ms: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<Vec<Value>> {
                self.send(
                    Request::new("ts.aggregate")
                        .with_path(path)
                        .with_opt("agg", agg)
                        .with_opt("bucket_ms", bucket_ms)
                        .with_opt("from_ms", from_ms)
                        .with_opt("to_ms", to_ms)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_array()
            }

            pub async fn ts_len(&self, path: &str) -> Result<i64> {
                self.ts_len_with_consistency(path, None).await
            }

            /// Like [`ts_len`](Self::ts_len), with an explicit consistency level.
            pub async fn ts_len_with_consistency(
                &self,
                path: &str,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("ts.len")
                        .with_path(path)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn bit_get(&self, path: &str, offset: i64) -> Result<i64> {
                self.bit_get_with_consistency(path, offset, None).await
            }

            /// Like [`bit_get`](Self::bit_get), with an explicit consistency level.
            pub async fn bit_get_with_consistency(
                &self,
                path: &str,
                offset: i64,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("bit.get")
                        .with_path(path)
                        .with_opt("offset", offset)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn bit_set(&self, path: &str, offset: i64, value: i64) -> Result<i64> {
                self.bit_set_with_consistency(path, offset, value, None)
                    .await
            }

            /// Like [`bit_set`](Self::bit_set), with an explicit consistency level.
            pub async fn bit_set_with_consistency(
                &self,
                path: &str,
                offset: i64,
                value: i64,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("bit.set")
                        .with_path(path)
                        .with_value(value)
                        .with_opt("offset", offset)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn bit_count(
                &self,
                path: &str,
                start: Option<i64>,
                end: Option<i64>,
            ) -> Result<i64> {
                self.bit_count_with_consistency(path, start, end, None)
                    .await
            }

            /// Like [`bit_count`](Self::bit_count), with an explicit consistency level.
            pub async fn bit_count_with_consistency(
                &self,
                path: &str,
                start: Option<i64>,
                end: Option<i64>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("bit.count")
                        .with_path(path)
                        .with_opt("start", start)
                        .with_opt("end", end)
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            pub async fn bit_op(&self, path: &str, op: &str, sources: &[&str]) -> Result<i64> {
                self.bit_op_with_consistency(path, op, sources, None).await
            }

            /// Like [`bit_op`](Self::bit_op), with an explicit consistency level.
            pub async fn bit_op_with_consistency(
                &self,
                path: &str,
                op: &str,
                sources: &[&str],
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.send(
                    Request::new("bit.op")
                        .with_path(path)
                        .with_opt("op", op)
                        .with_opt("sources", texts(sources))
                        .with_opt("consistency", consistency),
                )
                .await?
                .into_i64()
            }

            // --- Secondary Indexes ---

            pub async fn index_create(&self, name: &str, prefix: &str, field: &str) -> Result<Map> {
                self.send(
                    Request::new("index.create")
                        .with_path(prefix)
                        .with_opt("name", name)
                        .with_opt("field", field),
                )
                .await?
                .into_map()
            }

            pub async fn index_drop(&self, name: &str) -> Result<bool> {
                self.send(Request::new("index.drop").with_opt("name", name))
                    .await?
                    .into_bool()
            }

            pub async fn index_list(&self) -> Result<Vec<Value>> {
                self.send(Request::new("index.list")).await?.into_array()
            }

            pub async fn index_query(
                &self,
                name: &str,
                value: impl Into<Value>,
                include_values: bool,
            ) -> Result<Value> {
                self.index_query_with_consistency(name, value, include_values, None)
                    .await
            }

            /// Like [`index_query`](Self::index_query), with an explicit consistency level.
            pub async fn index_query_with_consistency(
                &self,
                name: &str,
                value: impl Into<Value>,
                include_values: bool,
                consistency: Option<&str>,
            ) -> Result<Value> {
                self.send(
                    Request::new("index.query")
                        .with_value(value)
                        .with_opt("name", name)
                        .with_opt("include_values", include_values.then_some(true))
                        .with_opt("consistency", consistency),
                )
                .await
            }

            // --- Objects ---

            /// Has an object do something (see `guides/OBJECTS.md` of the server). `path` ends with the name of the method,
            /// and `arguments` is a map. Unless `consistency` says something else, this waits until the effects are durable.
            ///
            /// Fails with the code `REFUSED` if the method returned an error. Nothing has changed then.
            ///
            /// ```no_run
            /// # async fn example(client: tremula::Client) -> tremula::Result<()> {
            /// let arguments = tremula::tremula_map! { "quantity" => 2 };
            /// client.call_method("sales.shoes.reserve", Some(arguments), None).await?;
            /// # Ok(()) }
            /// ```
            pub async fn call_method(
                &self,
                path: &str,
                arguments: Option<Map>,
                consistency: Option<&str>,
            ) -> Result<Value> {
                self.send(
                    Request::new("call")
                        .with_path(path)
                        .with_value(arguments)
                        .with_opt("consistency", consistency),
                )
                .await
            }

            /// Asks the gates whether what is at `path` already, by default everything, would be accepted. Changes nothing.
            /// The result describes up to `examples` problems, by default 20.
            pub async fn gate_check(
                &self,
                path: Option<&str>,
                examples: Option<i64>,
            ) -> Result<Map> {
                self.send(
                    Request::new("gate.check")
                        .with_path(path.unwrap_or("."))
                        .with_opt("examples", examples.unwrap_or(20)),
                )
                .await?
                .into_map()
            }

            // --- Plugins ---

            /// Uploads a component or its settings. Returns the hash that [`PluginAttachOptions`] needs.
            pub async fn plugin_put(&self, bytes: impl Into<Vec<u8>>) -> Result<String> {
                let mut stored = self
                    .send(Request::new("plugin.put").with_value(bytes.into()))
                    .await?
                    .into_map()?;
                stored.remove("digest").unwrap_or(Value::Null).into_string()
            }

            /// Attaches a component to the objects at `pattern`, or replaces the one with the same pattern and name.
            /// Whatever `opts` doesn't say stays as it is.
            ///
            /// Returns once all nodes use it, which can take a minute and more. If it validates changes, everything that is there
            /// already is checked first. If any of that is refused, this fails with the code `INVALIDDATA` and changes nothing,
            /// unless `force` is set. See `guides/GATES.md` of the server for what the result has.
            pub async fn plugin_attach(
                &self,
                pattern: &str,
                name: &str,
                opts: PluginAttachOptions,
            ) -> Result<Map> {
                self.send(opts.on(plugin_request("plugin.attach", pattern, name)))
                    .await?
                    .into_map()
            }

            /// Goes back to the version of a plugin that was there before. Doing that twice leads back again, so this is never
            /// repeated automatically: if the connection is lost, [`plugin_list`](Self::plugin_list) tells which version it is.
            pub async fn plugin_roll_back(
                &self,
                pattern: &str,
                name: &str,
                force: bool,
            ) -> Result<Map> {
                self.send(
                    plugin_request("plugin.attach", pattern, name)
                        .with_opt("former", true)
                        .with_opt("force", force.then_some(true)),
                )
                .await?
                .into_map()
            }

            pub async fn plugin_detach(&self, pattern: &str, name: &str) -> Result<Map> {
                self.send(plugin_request("plugin.detach", pattern, name))
                    .await?
                    .into_map()
            }

            /// What is attached, and which nodes can use it.
            pub async fn plugin_list(&self) -> Result<Map> {
                self.send(Request::new("plugin.list")).await?.into_map()
            }

            /// Deletes components and settings that aren't attached, and weren't until the last change. Returns their hashes.
            pub async fn plugin_prune(&self) -> Result<Vec<String>> {
                let mut pruned = self.send(Request::new("plugin.prune")).await?.into_map()?;
                strings(pruned.remove("deleted").unwrap_or(Value::Null))
            }
        }
    };
}

/// What a single connection can do besides: compiled paths, and subscriptions. This also needs
/// `subscribe(&self, Request, usize) -> Result<Subscription>`.
macro_rules! connection_operations {
    ($client:ident) => {
        impl $client {
            /// Sends a command using a raw binary path plan (`"PI"`) or prepared handle (`"PH"`)
            /// with optional positional `params`.
            pub async fn call_plan(
                &self,
                op: &str,
                plan: &[u8],
                value: Option<Value>,
                params: Option<Vec<Value>>,
                opts: Option<Map>,
            ) -> Result<Value> {
                let request = Request {
                    path: Some(plan.into()),
                    ..plain_request(op, None, value, opts)
                };
                self.send(request.with_opt("params", params)).await
            }

            /// Prepares a path expression on this connection and returns its 6-byte `"PH"` handle.
            pub async fn prepare_path(&self, path: &str) -> Result<Vec<u8>> {
                self.send(Request::new("path.prepare").with_path(path))
                    .await?
                    .into_bytes()
            }

            /// Like [`prepare_path`](Self::prepare_path), for a binary path plan (`"PI"`).
            pub async fn prepare_plan(&self, plan: &[u8]) -> Result<Vec<u8>> {
                self.send(Request::new("path.prepare").with_path(plan))
                    .await?
                    .into_bytes()
            }

            /// Like `get`, with a binary path plan or prepared handle.
            pub async fn get_plan(
                &self,
                plan: &[u8],
                params: Option<Vec<Value>>,
                consistency: Option<&str>,
            ) -> Result<Value> {
                self.call_plan("get", plan, None, params, consistency_opts(consistency))
                    .await
            }

            /// Like `set`, with a binary path plan or prepared handle.
            pub async fn set_plan(
                &self,
                plan: &[u8],
                value: impl Into<Value>,
                params: Option<Vec<Value>>,
                opts: SetOptions,
            ) -> Result<bool> {
                self.call_plan("set", plan, Some(value.into()), params, opts.into_map())
                    .await?
                    .into_bool()
            }

            /// Like `del`, with a binary path plan or prepared handle.
            pub async fn del_plan(
                &self,
                plan: &[u8],
                params: Option<Vec<Value>>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                self.call_plan("del", plan, None, params, consistency_opts(consistency))
                    .await?
                    .into_i64()
            }

            /// Like `exists`, with a binary path plan or prepared handle.
            pub async fn exists_plan(
                &self,
                plan: &[u8],
                params: Option<Vec<Value>>,
                consistency: Option<&str>,
            ) -> Result<bool> {
                self.call_plan("exists", plan, None, params, consistency_opts(consistency))
                    .await?
                    .into_bool()
            }

            /// Like `incr`, with a binary path plan or prepared handle.
            pub async fn incr_plan(
                &self,
                plan: &[u8],
                delta: i64,
                params: Option<Vec<Value>>,
                consistency: Option<&str>,
            ) -> Result<i64> {
                let value = (delta != 1).then_some(Value::Int(delta));
                self.call_plan("incr", plan, value, params, consistency_opts(consistency))
                    .await?
                    .into_i64()
            }

            // --- Live Push Subscriptions ---

            /// Watches changes at, below, or above `path` (use `"."` for the entire tree).
            pub async fn watch(&self, path: &str) -> Result<Subscription> {
                self.watch_with_buffer(path, DEFAULT_SUBSCRIPTION_BUFFER)
                    .await
            }

            /// Watches `path` with an explicit local event buffer size.
            pub async fn watch_with_buffer(
                &self,
                path: &str,
                buffer_size: usize,
            ) -> Result<Subscription> {
                self.subscribe(Request::new("watch").with_path(path), buffer_size)
                    .await
            }

            /// Follows entries appended to a stream at `path`, replaying after `after` (use `"$"` for live only).
            pub async fn stream_follow(&self, path: &str, after: &str) -> Result<Subscription> {
                self.stream_follow_with_buffer(path, after, DEFAULT_SUBSCRIPTION_BUFFER)
                    .await
            }

            /// Follows a stream with an explicit local event buffer size.
            pub async fn stream_follow_with_buffer(
                &self,
                path: &str,
                after: &str,
                buffer_size: usize,
            ) -> Result<Subscription> {
                self.subscribe(
                    Request::new("stream.follow")
                        .with_path(path)
                        .with_opt("after", after),
                    buffer_size,
                )
                .await
            }

            /// Opens a live query subscription that emits an `initial` result and `update` events on changes.
            pub async fn live_query(&self, query_path: &str) -> Result<Subscription> {
                self.live_query_with_buffer(query_path, DEFAULT_SUBSCRIPTION_BUFFER)
                    .await
            }

            /// Opens a live query subscription with an explicit local event buffer size.
            pub async fn live_query_with_buffer(
                &self,
                query_path: &str,
                buffer_size: usize,
            ) -> Result<Subscription> {
                self.subscribe(
                    Request::new("live_query").with_path(query_path),
                    buffer_size,
                )
                .await
            }
        }
    };
}

operations!(Client);
operations!(ClusterClient);
operations!(IdentifiedClient);
operations!(IdentifiedClusterClient);
connection_operations!(Client);
connection_operations!(IdentifiedClient);

pub(crate) fn plain_request(
    op: &str,
    path: Option<&str>,
    value: Option<Value>,
    opts: Option<Map>,
) -> Request {
    Request {
        op: op.to_owned(),
        path: path.map(Into::into),
        value: value.filter(|v| !v.is_null()),
        opts: opts.filter(|m| !m.is_empty()),
    }
}

fn plugin_request(op: &str, pattern: &str, name: &str) -> Request {
    Request::new(op)
        .with_opt("pattern", pattern)
        .with_opt("name", name)
}

fn consistency_opts(consistency: Option<&str>) -> Option<Map> {
    consistency.map(|level| Map::from([("consistency".into(), level.into())]))
}

fn optional<T>(value: Value, convert: impl Fn(Value) -> Result<T>) -> Result<Option<T>> {
    match value {
        Value::Null => Ok(None),
        other => convert(other).map(Some),
    }
}

fn strings(value: Value) -> Result<Vec<String>> {
    value
        .into_array()?
        .into_iter()
        .map(Value::into_string)
        .collect()
}

fn texts(items: &[&str]) -> Vec<Value> {
    items.iter().map(|item| Value::from(*item)).collect()
}

fn pairs(entries: Vec<(Value, f64)>) -> Vec<Value> {
    let pair = |(member, score)| Value::Array(vec![member, Value::Float(score)]);
    entries.into_iter().map(pair).collect()
}
