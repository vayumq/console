// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The kinds of group that DescribeGroups does not know: consumer groups on the new protocol
//! (KIP-848), share groups (queues, KIP-932) and Kafka Streams groups (KIP-1071). It calls them Dead.

use anyhow::{Context, Result, bail};
use vayumq_client as client;
use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::buf::{ByteBuf, ByteBufMut};
use vayumq_client::kafka_protocol::protocol::{
    Decodable, Encodable, HeaderVersion, Message, Request, StrBytes, VersionRange,
};

use super::cluster::{Cluster, Meta};
use super::ops;

/// A request at a fixed version that vayumq-client does not have in its own list, so it would not
/// send it. It leaves as Metadata, which every broker has, with key and version in the frame corrected.
// ponytail: once vayumq-client lists these APIs, delete this and send the requests themselves.
#[derive(Debug, Clone, PartialEq)]
struct At<R, const V: i16>(R);

const ANY: VersionRange = VersionRange {
    min: 0,
    max: i16::MAX,
};

impl<R: Request, const V: i16> Message for At<R, V> {
    const VERSIONS: VersionRange = ANY;
    const DEPRECATED_VERSIONS: Option<VersionRange> = None;
}
impl<R: Request, const V: i16> HeaderVersion for At<R, V> {
    fn header_version(_: i16) -> i16 {
        R::header_version(V)
    }
}
impl<R: Request, const V: i16> Encodable for At<R, V> {
    fn encode<B: ByteBufMut>(&self, buf: &mut B, _: i16) -> Result<()> {
        // The frame so far: 4 bytes of length, then the header: API key, version.
        let head = buf.range(4..8);
        if head[..2] != MetadataRequest::KEY.to_be_bytes() {
            bail!("unexpected request frame");
        }
        head[..2].copy_from_slice(&R::KEY.to_be_bytes());
        head[2..].copy_from_slice(&V.to_be_bytes());
        self.0.encode(buf, V)
    }
    fn compute_size(&self, _: i16) -> Result<usize> {
        self.0.compute_size(V)
    }
}
impl<R: Request, const V: i16> Decodable for At<R, V> {
    fn decode<B: ByteBuf>(buf: &mut B, _: i16) -> Result<Self> {
        R::decode(buf, V).map(At)
    }
}
impl<R: Request + 'static, const V: i16> Request for At<R, V> {
    const KEY: i16 = MetadataRequest::KEY;
    type Response = Answer<R::Response, V>;
}

#[derive(Debug, Clone, PartialEq)]
struct Answer<T, const V: i16>(T);

impl<T: Message, const V: i16> Message for Answer<T, V> {
    const VERSIONS: VersionRange = ANY;
    const DEPRECATED_VERSIONS: Option<VersionRange> = None;
}
impl<T: HeaderVersion, const V: i16> HeaderVersion for Answer<T, V> {
    fn header_version(_: i16) -> i16 {
        T::header_version(V)
    }
}
impl<T: Encodable, const V: i16> Encodable for Answer<T, V> {
    fn encode<B: ByteBufMut>(&self, buf: &mut B, _: i16) -> Result<()> {
        self.0.encode(buf, V)
    }
    fn compute_size(&self, _: i16) -> Result<usize> {
        self.0.compute_size(V)
    }
}
impl<T: Decodable, const V: i16> Decodable for Answer<T, V> {
    fn decode<B: ByteBuf>(buf: &mut B, _: i16) -> Result<Self> {
        T::decode(buf, V).map(Answer)
    }
}

pub(super) struct Member {
    pub id: String,
    pub instance: Option<String>,
    pub client: String,
    pub host: String,
    pub assigned: Vec<(String, Vec<i32>)>,
}

/// A group of any kind. `kind` is its protocol type: consumer, connect, share, streams.
pub(super) struct Described {
    pub kind: String,
    pub state: String,
    pub protocol: String,
    pub members: Vec<Member>,
}

fn gid(g: &str) -> GroupId {
    GroupId(StrBytes::from_string(g.to_string()))
}

impl Cluster {
    /// Every group and its kind.
    pub(super) async fn list_groups(&self, m: &Meta) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = vec![];
        for b in &m.brokers {
            if let Ok(r) = self.call(b.id, ListGroupsRequest::default()).await {
                out.extend(
                    r.groups
                        .into_iter()
                        .map(|g| (g.group_id.0.to_string(), g.protocol_type.to_string())),
                );
            }
        }
        out.sort();
        out.dedup_by(|a, b| a.0 == b.0);
        out
    }

    /// `kind` when the list of groups said it. Without it the list is read, but only for a group
    /// that DescribeGroups cannot tell about.
    pub(super) async fn describe_group(&self, g: &str, kind: Option<&str>) -> Result<Described> {
        let kind = match kind {
            Some(k @ ("share" | "streams")) => k.to_string(),
            _ => {
                let old = self.describe_classic(g).await;
                match &old {
                    Ok(d) if d.state != "Dead" => return old,
                    Err(e) if !e.to_string().contains("GROUP_ID_NOT_FOUND") => return old,
                    _ => {}
                }
                let kind = match kind {
                    Some(k) => Some(k.to_string()),
                    None => {
                        let m = self.meta().await?;
                        let all = self.list_groups(&m).await;
                        all.into_iter().find(|x| x.0 == g).map(|x| x.1)
                    }
                };
                match kind.as_deref() {
                    Some("share" | "streams") => kind.unwrap(),
                    // Its last member may just have left: then the first answer stands.
                    Some("consumer") => return self.describe_consumer(g).await.or(old),
                    _ => return old,
                }
            }
        };
        if kind == "share" {
            self.describe_share(g).await
        } else {
            self.describe_streams(g).await
        }
    }

    async fn describe_classic(&self, g: &str) -> Result<Described> {
        let req = DescribeGroupsRequest::default().with_groups(vec![gid(g)]);
        let r = self
            .group_call(g, req, |r| r.groups.first().map_or(0, |g| g.error_code))
            .await?;
        let d = r
            .groups
            .into_iter()
            .next()
            .context("empty DescribeGroups response")?;
        client::check(d.error_code, &format!("describe group {g}"))?;
        Ok(Described {
            kind: d.protocol_type.to_string(),
            state: d.group_state.to_string(),
            protocol: d.protocol_data.to_string(),
            members: d
                .members
                .into_iter()
                .map(|m| Member {
                    id: m.member_id.to_string(),
                    instance: m.group_instance_id.map(|s| s.to_string()),
                    client: m.client_id.to_string(),
                    host: m.client_host.to_string(),
                    assigned: ops::assignment(&m.member_assignment),
                })
                .collect(),
        })
    }

    async fn describe_consumer(&self, g: &str) -> Result<Described> {
        let req = ConsumerGroupDescribeRequest::default().with_group_ids(vec![gid(g)]);
        let r = self
            .group_call(g, At::<_, 0>(req), |r| {
                r.0.groups.first().map_or(0, |g| g.error_code)
            })
            .await?;
        let d =
            r.0.groups
                .into_iter()
                .next()
                .context("empty ConsumerGroupDescribe response")?;
        client::check(d.error_code, &format!("describe group {g}"))?;
        Ok(Described {
            kind: "consumer".into(),
            state: d.group_state.to_string(),
            protocol: d.assignor_name.to_string(),
            members: d
                .members
                .into_iter()
                .map(|m| Member {
                    id: m.member_id.to_string(),
                    instance: m.instance_id.map(|s| s.to_string()),
                    client: m.client_id.to_string(),
                    host: m.client_host.to_string(),
                    assigned: m
                        .assignment
                        .topic_partitions
                        .into_iter()
                        .map(|t| (t.topic_name.0.to_string(), t.partitions))
                        .collect(),
                })
                .collect(),
        })
    }

    async fn describe_share(&self, g: &str) -> Result<Described> {
        let req = ShareGroupDescribeRequest::default().with_group_ids(vec![gid(g)]);
        let r = self
            .group_call(g, At::<_, 1>(req), |r| {
                r.0.groups.first().map_or(0, |g| g.error_code)
            })
            .await?;
        let d =
            r.0.groups
                .into_iter()
                .next()
                .context("empty ShareGroupDescribe response")?;
        client::check(d.error_code, &format!("describe group {g}"))?;
        Ok(Described {
            kind: "share".into(),
            state: d.group_state.to_string(),
            protocol: d.assignor_name.to_string(),
            members: d
                .members
                .into_iter()
                .map(|m| Member {
                    id: m.member_id.to_string(),
                    instance: None,
                    client: m.client_id.to_string(),
                    host: m.client_host.to_string(),
                    assigned: m
                        .assignment
                        .topic_partitions
                        .into_iter()
                        .map(|t| (t.topic_name.0.to_string(), t.partitions))
                        .collect(),
                })
                .collect(),
        })
    }

    /// Streams assigns tasks: one partition of every topic a part of the app (a subtopology) reads.
    async fn describe_streams(&self, g: &str) -> Result<Described> {
        let req = StreamsGroupDescribeRequest::default().with_group_ids(vec![gid(g)]);
        let r = self
            .group_call(g, At::<_, 0>(req), |r| {
                r.0.groups.first().map_or(0, |g| g.error_code)
            })
            .await?;
        let d =
            r.0.groups
                .into_iter()
                .next()
                .context("empty StreamsGroupDescribe response")?;
        client::check(d.error_code, &format!("describe group {g}"))?;
        let reads = |id: &StrBytes| -> Vec<String> {
            let subs = d
                .topology
                .iter()
                .flat_map(|t| t.subtopologies.iter().flatten());
            subs.filter(|s| s.subtopology_id == *id)
                .flat_map(|s| {
                    let made = s.repartition_source_topics.iter().map(|t| &t.name);
                    s.source_topics.iter().chain(made).map(|t| t.0.to_string())
                })
                .collect()
        };
        let members = d
            .members
            .iter()
            .map(|m| Member {
                id: m.member_id.to_string(),
                instance: m.instance_id.as_ref().map(|s| s.to_string()),
                client: m.client_id.to_string(),
                host: m.client_host.to_string(),
                assigned: m
                    .assignment
                    .active_tasks
                    .iter()
                    .flat_map(|t| {
                        reads(&t.subtopology_id)
                            .into_iter()
                            .map(|n| (n, t.partitions.clone()))
                    })
                    .collect(),
            })
            .collect();
        Ok(Described {
            kind: "streams".into(),
            state: d.group_state.to_string(),
            protocol: d.assignor_name.as_deref().unwrap_or("").to_string(),
            members,
        })
    }

    /// Where a share group is: every message before this offset is done.
    pub(super) async fn share_starts(&self, g: &str) -> Result<Vec<(String, i32, i64)>> {
        use describe_share_group_offsets_request::DescribeShareGroupOffsetsRequestGroup as Asked;
        let req = DescribeShareGroupOffsetsRequest::default().with_groups(vec![
            Asked::default().with_group_id(gid(g)).with_topics(None),
        ]);
        let r = self
            .group_call(g, At::<_, 0>(req), |r| {
                r.0.groups.first().map_or(0, |g| g.error_code)
            })
            .await?;
        let d =
            r.0.groups
                .into_iter()
                .next()
                .context("empty DescribeShareGroupOffsets response")?;
        client::check(d.error_code, &format!("read the position of group {g}"))?;
        let mut v: Vec<_> = d
            .topics
            .into_iter()
            .flat_map(|t| {
                let name = t.topic_name.0.to_string();
                t.partitions
                    .into_iter()
                    .filter(|p| p.error_code == 0 && p.start_offset >= 0)
                    .map(move |p| (name.clone(), p.partition_index, p.start_offset))
            })
            .collect();
        v.sort();
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn a_request_goes_out_under_its_own_key_and_version() {
        let mut buf = BytesMut::from(&[0u8, 0, 0, 0, 0, 3, 0, 12][..]);
        let req = ShareGroupDescribeRequest::default().with_group_ids(vec![gid("jobs")]);
        At::<_, 1>(req.clone()).encode(&mut buf, 12).unwrap();
        assert_eq!(buf[4..8], [0, 77, 0, 1]);
        let mut body = BytesMut::new();
        req.encode(&mut body, 1).unwrap();
        assert_eq!(buf[8..], body[..]);
        let mut other = BytesMut::from(&[0u8; 8][..]);
        assert!(At::<_, 1>(req).encode(&mut other, 1).is_err());
    }
}
