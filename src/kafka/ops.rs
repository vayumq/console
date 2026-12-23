// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Pure helpers of the admin layer: offset-reset planning, config validation, cluster kind,
//! and the admin requests (configs, partitions, ACLs, offsets, records, reassignments).

use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde_json::{Value, json};

// ---------------------------------------------------------------------------
// Consumer group offset reset, with kafka-consumer-groups.sh --reset-offsets semantics:
// reference/kafka/tools/src/main/java/org/apache/kafka/tools/consumer/group/ConsumerGroupCommand.java
// (resetOffsets: only Empty/Dead groups; dry run unless executed) and
// reference/kafka/tools/src/main/java/org/apache/kafka/tools/GroupOffsetsResetter.java
// (checkOffsetsRange clamps to [log start, log end]; a timestamp with no offset falls back to the
// log end; shift-by needs a committed offset). Kafbat kafka-ui's OffsetsResetService does the same.

#[derive(Debug, Clone, PartialEq)]
pub enum ResetTo {
    Earliest,
    Latest,
    Offset(i64),
    Shift(i64),
    Time(i64),
}

impl ResetTo {
    pub fn parse(v: &Value) -> Result<ResetTo> {
        let n = |k: &str| {
            v[k].as_i64()
                .or_else(|| v[k].as_str().and_then(|s| s.trim().parse().ok()))
        };
        Ok(match v["to"].as_str() {
            Some("earliest") => ResetTo::Earliest,
            Some("latest") => ResetTo::Latest,
            Some("offset") => ResetTo::Offset(
                n("offset").ok_or_else(|| anyhow::anyhow!("offset must be a number"))?,
            ),
            Some("shift") => ResetTo::Shift(
                n("by")
                    .ok_or_else(|| anyhow::anyhow!("by must be a number (negative moves back)"))?,
            ),
            Some("time") => ResetTo::Time(
                n("at").ok_or_else(|| anyhow::anyhow!("at must be epoch milliseconds"))?,
            ),
            _ => bail!("to must be earliest, latest, offset, shift or time"),
        })
    }
}

/// Kafka resets only groups with no running consumers.
pub fn check_resettable(group: &str, state: &str) -> Result<()> {
    match state {
        "Empty" | "Dead" | "" => Ok(()),
        s => {
            bail!(
                "Offsets can only be reset while the group is inactive (stop its consumers first): '{group}' is {s}"
            )
        }
    }
}

/// The new committed offset of one partition. `by_time` is ListOffsets(timestamp) (-1 = none).
pub fn reset_target(
    to: &ResetTo,
    current: Option<i64>,
    start: i64,
    end: i64,
    by_time: Option<i64>,
) -> Result<i64> {
    let clamp = |o: i64| o.clamp(start, end.max(start));
    Ok(match to {
        ResetTo::Earliest => start,
        ResetTo::Latest => end,
        ResetTo::Offset(o) => clamp(*o),
        ResetTo::Shift(by) => clamp(
            current.ok_or_else(|| {
                anyhow::anyhow!("can't shift: this partition has no committed offset")
            })? + by,
        ),
        ResetTo::Time(_) => match by_time {
            Some(o) if o >= 0 => clamp(o),
            _ => end,
        },
    })
}

/// Which partitions a reset touches, as kafka-consumer-groups.sh: `topic` (optionally with
/// `partitions`) = every partition of that topic; no topic = every partition the group has
/// committed (--all-topics).
pub fn reset_scope(
    v: &Value,
    committed: &[(String, i32, i64)],
    parts_of: impl Fn(&str) -> Option<Vec<i32>>,
) -> Result<Vec<(String, i32)>> {
    let mut out: Vec<(String, i32)> = match v["topic"].as_str().filter(|t| !t.is_empty()) {
        Some(t) => {
            let all = parts_of(t).ok_or_else(|| anyhow::anyhow!("no topic {t}"))?;
            let want: Option<Vec<i32>> = v["partitions"].as_array().map(|a| {
                a.iter()
                    .filter_map(|p| p.as_i64().map(|p| p as i32))
                    .collect()
            });
            if let Some(w) = &want
                && let Some(bad) = w.iter().find(|p| !all.contains(p))
            {
                bail!("partition {bad} does not exist in {t}");
            }
            all.into_iter()
                .filter(|p| want.as_ref().is_none_or(|w| w.contains(p)))
                .map(|p| (t.to_string(), p))
                .collect()
        }
        None => committed.iter().map(|c| (c.0.clone(), c.1)).collect(),
    };
    out.sort();
    out.dedup();
    if out.is_empty() {
        bail!("nothing to reset: the group has no committed offsets; pick a topic");
    }
    Ok(out)
}

type Offs = HashMap<(String, i32), i64>;
/// (topic, partition, new offset) to commit.
type Commit = (String, i32, i64);

/// Rows to show and (topic, partition, new offset) to commit.
pub fn reset_plan(
    to: &ResetTo,
    tps: &[(String, i32)],
    committed: &[(String, i32, i64)],
    starts: &Offs,
    ends: &Offs,
    by_time: &Offs,
) -> Result<(Vec<Value>, Vec<Commit>)> {
    let (mut rows, mut commit) = (vec![], vec![]);
    for (t, p) in tps {
        let k = (t.clone(), *p);
        let (Some(&start), Some(&end)) = (starts.get(&k), ends.get(&k)) else {
            bail!("can't read the offsets of {t}-{p} (no leader?)")
        };
        let cur = committed
            .iter()
            .find(|c| c.0 == *t && c.1 == *p)
            .map(|c| c.2);
        let target = reset_target(to, cur, start, end, by_time.get(&k).copied())
            .map_err(|e| anyhow::anyhow!("{t}-{p}: {e}"))?;
        rows.push(plan_row(t, *p, cur, start, end, target));
        commit.push((t.clone(), *p, target));
    }
    Ok((rows, commit))
}

/// One row of the plan shown before (and after) a reset.
pub fn plan_row(
    topic: &str,
    p: i32,
    current: Option<i64>,
    start: i64,
    end: i64,
    target: i64,
) -> Value {
    json!({"topic": topic, "partition": p, "current": current, "start": start, "end": end, "target": target,
           "lag_before": current.map(|c| (end - c).max(0)), "lag_after": (end - target).max(0),
           "moves": current.map_or(target - start, |c| target - c)})
}

// ---------------------------------------------------------------------------
// Topic config edits: checked here for a clear message, then by the broker.

pub fn validate_config(name: &str, value: &str) -> Result<(), String> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'.' || c == b'_')
    {
        return Err(format!("{name:?} is not a config name"));
    }
    let v = value.trim();
    let int = |min: i64| match v.parse::<i64>() {
        Ok(n) if n >= min => Ok(()),
        Ok(_) => Err(format!("{name} must be at least {min}")),
        Err(_) => Err(format!("{name} must be a whole number")),
    };
    let one_of = |opts: &[&str]| {
        if opts.contains(&v) {
            Ok(())
        } else {
            Err(format!("{name} must be one of: {}", opts.join(", ")))
        }
    };
    match name {
        "cleanup.policy" => {
            let parts: Vec<&str> = v.split(',').map(str::trim).collect();
            if !parts.is_empty() && parts.iter().all(|p| *p == "delete" || *p == "compact") {
                Ok(())
            } else {
                Err("cleanup.policy must be delete, compact or compact,delete".into())
            }
        }
        "retention.ms" | "retention.bytes" | "local.retention.ms" | "local.retention.bytes" => {
            int(-2)
        }
        "min.cleanable.dirty.ratio" => match v.parse::<f64>() {
            Ok(f) if (0.0..=1.0).contains(&f) => Ok(()),
            _ => Err("min.cleanable.dirty.ratio must be between 0 and 1 (for example 0.5)".into()),
        },
        "min.insync.replicas" => int(1),
        "segment.bytes" => int(14),
        "max.message.bytes" => int(0),
        "message.timestamp.type" => one_of(&["CreateTime", "LogAppendTime"]),
        "compression.type" => {
            one_of(&["producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"])
        }
        "unclean.leader.election.enable" | "preallocate" | "message.downconversion.enable" => {
            one_of(&["true", "false"])
        }
        n if n.ends_with(".ms") || n.ends_with(".bytes") => int(0),
        _ => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Which software runs the cluster (shown in the header; decides the VayuMQ-only panels).

/// VayuMQ reports cluster id "vayumq" (server.rs, admin.rs); Redpanda ids start with "redpanda."
/// (observed as a black box: Metadata of redpandadata/redpanda v26.3); anything else is treated
/// as Apache Kafka (KRaft ids are 22-character base64 UUIDs).
pub fn detect_kind(cluster_id: Option<&str>) -> &'static str {
    match cluster_id.unwrap_or("") {
        id if id == "vayumq" || id.starts_with("vayumq") => "vayumq",
        id if id.starts_with("redpanda") => "redpanda",
        _ => "kafka",
    }
}

pub fn kind_label(kind: &str) -> &'static str {
    match kind {
        "vayumq" => "VayuMQ",
        "redpanda" => "Redpanda",
        _ => "Apache Kafka",
    }
}

// ---------------------------------------------------------------------------
// Admin requests built once, sent by either backend (in process or over the wire).

use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::StrBytes;

fn sb(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

/// `{"set": {"retention.ms": "86400000"}, "delete": ["segment.ms"]}` (delete = back to default).
pub fn alter_configs_request(
    resource_type: i8,
    name: &str,
    v: &Value,
) -> Result<IncrementalAlterConfigsRequest> {
    use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
    let mut configs = vec![];
    for (k, val) in v["set"].as_object().into_iter().flatten() {
        let val = val
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| val.to_string());
        validate_config(k, &val).map_err(|e| anyhow::anyhow!(e))?;
        configs.push(
            AlterableConfig::default()
                .with_name(sb(k))
                .with_config_operation(0)
                .with_value(Some(sb(val.trim()))),
        );
    }
    for k in v["delete"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        configs.push(
            AlterableConfig::default()
                .with_name(sb(k))
                .with_config_operation(1)
                .with_value(None),
        );
    }
    if configs.is_empty() {
        bail!("nothing to change: send set and/or delete");
    }
    Ok(IncrementalAlterConfigsRequest::default()
        .with_validate_only(v["validate_only"].as_bool().unwrap_or(false))
        .with_resources(vec![
            AlterConfigsResource::default()
                .with_resource_type(resource_type)
                .with_resource_name(sb(name))
                .with_configs(configs),
        ]))
}

pub fn alter_configs_result(r: IncrementalAlterConfigsResponse) -> Result<Value> {
    for x in &r.responses {
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| err_name(x.error_code))
            );
        }
    }
    Ok(json!({"ok": true}))
}

pub fn create_partitions_request(topic: &str, count: i64) -> Result<CreatePartitionsRequest> {
    let count = i32::try_from(count)
        .ok()
        .filter(|c| *c >= 1)
        .ok_or_else(|| anyhow::anyhow!("count must be a positive number"))?;
    Ok(CreatePartitionsRequest::default()
        .with_timeout_ms(30_000)
        .with_topics(vec![
            create_partitions_request::CreatePartitionsTopic::default()
                .with_name(vayumq_client::topic_name(topic))
                .with_count(count)
                .with_assignments(None),
        ]))
}

pub fn create_partitions_result(r: CreatePartitionsResponse) -> Result<Value> {
    for x in &r.results {
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| err_name(x.error_code))
            );
        }
    }
    Ok(json!({"ok": true}))
}

/// Resource types / patterns / operations / permissions by name or number (Kafka's enums).
fn acl_code(v: &Value, k: &str, names: &[(&str, i8)]) -> Result<i8> {
    if let Some(n) = v[k].as_i64() {
        return Ok(n as i8);
    }
    let s = v[k]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase()
        .replace([' ', '_', '-'], "");
    names
        .iter()
        .find(|(n, _)| *n == s)
        .map(|x| x.1)
        .ok_or_else(|| anyhow::anyhow!("unknown {k} {:?}", v[k]))
}
const RES: &[(&str, i8)] = &[
    ("topic", 2),
    ("group", 3),
    ("cluster", 4),
    ("transactionalid", 5),
    ("delegationtoken", 6),
    ("user", 7),
];
const PAT: &[(&str, i8)] = &[("literal", 3), ("prefixed", 4)];
const OPS: &[(&str, i8)] = &[
    ("all", 2),
    ("read", 3),
    ("write", 4),
    ("create", 5),
    ("delete", 6),
    ("alter", 7),
    ("describe", 8),
    ("clusteraction", 9),
    ("describeconfigs", 10),
    ("alterconfigs", 11),
    ("idempotentwrite", 12),
    ("createtokens", 13),
    ("describetokens", 14),
    ("twophasecommit", 15),
];
const PERM: &[(&str, i8)] = &[("deny", 2), ("allow", 3)];

pub struct AclSpec {
    pub resource_type: i8,
    pub name: String,
    pub pattern: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission: i8,
}

pub fn acl_spec(v: &Value) -> Result<AclSpec> {
    let principal = v["principal"].as_str().unwrap_or("").trim().to_string();
    if !principal.contains(':') {
        bail!("principal must look like User:alice");
    }
    let mut name = v["name"].as_str().unwrap_or("").trim().to_string();
    let resource_type = acl_code(v, "resource_type", RES)?;
    if resource_type == 4 {
        name = "kafka-cluster".into();
    }
    if name.is_empty() {
        bail!("name the topic, group or transactional id (or * for all)");
    }
    Ok(AclSpec {
        resource_type,
        name,
        pattern: if v["pattern"].is_null() {
            3
        } else {
            acl_code(v, "pattern", PAT)?
        },
        principal,
        host: v["host"]
            .as_str()
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .unwrap_or("*")
            .to_string(),
        operation: acl_code(v, "operation", OPS)?,
        permission: if v["permission"].is_null() {
            3
        } else {
            acl_code(v, "permission", PERM)?
        },
    })
}

pub fn create_acls_request(a: &AclSpec) -> CreateAclsRequest {
    CreateAclsRequest::default().with_creations(vec![
        create_acls_request::AclCreation::default()
            .with_resource_type(a.resource_type)
            .with_resource_name(sb(&a.name))
            .with_resource_pattern_type(a.pattern)
            .with_principal(sb(&a.principal))
            .with_host(sb(&a.host))
            .with_operation(a.operation)
            .with_permission_type(a.permission),
    ])
}

pub fn create_acls_result(r: CreateAclsResponse) -> Result<Value> {
    for x in &r.results {
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| err_name(x.error_code))
            );
        }
    }
    Ok(json!({"ok": true}))
}

/// Deletes exactly this binding.
pub fn delete_acls_request(a: &AclSpec) -> DeleteAclsRequest {
    DeleteAclsRequest::default().with_filters(vec![
        delete_acls_request::DeleteAclsFilter::default()
            .with_resource_type_filter(a.resource_type)
            .with_resource_name_filter(Some(sb(&a.name)))
            .with_pattern_type_filter(a.pattern)
            .with_principal_filter(Some(sb(&a.principal)))
            .with_host_filter(Some(sb(&a.host)))
            .with_operation(a.operation)
            .with_permission_type(a.permission),
    ])
}

pub fn delete_acls_result(r: DeleteAclsResponse) -> Result<Value> {
    let mut n = 0;
    for x in &r.filter_results {
        if x.error_code != 0 {
            bail!(
                "{}",
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| err_name(x.error_code))
            );
        }
        n += x.matching_acls.len();
    }
    Ok(json!({"deleted": n}))
}

/// DescribeAcls for everything, flattened to the rows the Security screen shows.
pub fn describe_acls_request() -> DescribeAclsRequest {
    DescribeAclsRequest::default()
        .with_resource_type_filter(1)
        .with_resource_name_filter(None)
        .with_pattern_type_filter(1)
        .with_principal_filter(None)
        .with_host_filter(None)
        .with_operation(1)
        .with_permission_type(1)
}

pub fn acl_rows(r: &DescribeAclsResponse) -> Vec<Value> {
    r.resources
        .iter()
        .flat_map(|res| {
            res.acls.iter().map(move |a| {
                json!({"resource_type": res.resource_type, "name": res.resource_name.to_string(), "pattern": res.pattern_type,
                       "principal": a.principal.to_string(), "host": a.host.to_string(), "operation": a.operation, "permission": a.permission_type})
            })
        })
        .collect()
}

pub fn commit_request(group: &str, offsets: &[(String, i32, i64)]) -> OffsetCommitRequest {
    use offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
    let mut by: std::collections::BTreeMap<&str, Vec<OffsetCommitRequestPartition>> =
        Default::default();
    for (t, p, o) in offsets {
        by.entry(t.as_str()).or_default().push(
            OffsetCommitRequestPartition::default()
                .with_partition_index(*p)
                .with_committed_offset(*o)
                .with_committed_leader_epoch(-1),
        );
    }
    OffsetCommitRequest::default()
        .with_group_id(GroupId(sb(group)))
        .with_generation_id_or_member_epoch(-1)
        .with_member_id(sb(""))
        .with_topics(
            by.into_iter()
                .map(|(t, ps)| {
                    OffsetCommitRequestTopic::default()
                        .with_name(vayumq_client::topic_name(t))
                        .with_partitions(ps)
                })
                .collect(),
        )
}

pub fn commit_result(r: &OffsetCommitResponse) -> Result<()> {
    for t in &r.topics {
        for p in &t.partitions {
            if p.error_code != 0 {
                bail!(
                    "commit {}-{}: {}",
                    t.name.0,
                    p.partition_index,
                    err_name(p.error_code)
                );
            }
        }
    }
    Ok(())
}

pub fn delete_group_result(r: &DeleteGroupsResponse) -> Result<Value> {
    for g in &r.results {
        if g.error_code != 0 {
            bail!(
                "{}",
                match g.error_code {
                    68 => "the group still has members: stop its consumers first (NON_EMPTY_GROUP)"
                        .to_string(),
                    c => err_name(c),
                }
            );
        }
    }
    Ok(json!({"ok": true}))
}

/// Delete records body: `{"partition": 0, "offset": 600}`. No partition = every partition of the
/// topic (`parts`); no offset or -1 = up to the high watermark (everything written so far).
pub fn delete_records_spec(v: &Value, parts: &[i32]) -> Result<Vec<(i32, i64)>> {
    let offset = match &v["offset"] {
        Value::Null => -1,
        o => o
            .as_i64()
            .filter(|o| *o >= -1)
            .ok_or_else(|| anyhow::anyhow!("offset must be a number >= 0, or -1 for all"))?,
    };
    match &v["partition"] {
        Value::Null => Ok(parts.iter().map(|p| (*p, offset)).collect()),
        p => {
            let p = p
                .as_i64()
                .and_then(|p| i32::try_from(p).ok())
                .filter(|p| parts.contains(p));
            Ok(vec![(
                p.ok_or_else(|| anyhow::anyhow!("no such partition"))?,
                offset,
            )])
        }
    }
}

pub fn delete_records_request(topic: &str, spec: &[(i32, i64)]) -> DeleteRecordsRequest {
    use delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
    let parts = spec.iter().map(|(p, o)| {
        DeleteRecordsPartition::default()
            .with_partition_index(*p)
            .with_offset(*o)
    });
    DeleteRecordsRequest::default()
        .with_timeout_ms(10_000)
        .with_topics(vec![
            DeleteRecordsTopic::default()
                .with_name(vayumq_client::topic_name(topic))
                .with_partitions(parts.collect()),
        ])
}

/// `{"partitions": [{"partition": 0, "low_watermark": 600}]}`, or the first error.
pub fn delete_records_result(r: &DeleteRecordsResponse) -> Result<Value> {
    let mut out = vec![];
    for p in r.topics.iter().flat_map(|t| &t.partitions) {
        match p.error_code {
            0 => {
                out.push(json!({"partition": p.partition_index, "low_watermark": p.low_watermark}))
            }
            44 => bail!(
                "this topic is compacted only: records can be deleted when cleanup.policy includes delete"
            ),
            1 => bail!(
                "partition {}: the offset is past the end of the partition",
                p.partition_index
            ),
            c => bail!("partition {}: {}", p.partition_index, err_name(c)),
        }
    }
    out.sort_by_key(|x| x["partition"].as_i64());
    Ok(json!({ "partitions": out }))
}

pub fn offset_delete_request(group: &str, topic: &str, parts: &[i32]) -> OffsetDeleteRequest {
    use offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic};
    let ps = parts
        .iter()
        .map(|p| OffsetDeleteRequestPartition::default().with_partition_index(*p));
    OffsetDeleteRequest::default()
        .with_group_id(GroupId(sb(group)))
        .with_topics(vec![
            OffsetDeleteRequestTopic::default()
                .with_name(vayumq_client::topic_name(topic))
                .with_partitions(ps.collect()),
        ])
}

pub fn offset_delete_result(r: &OffsetDeleteResponse, topic: &str) -> Result<Value> {
    let why = |c: i16| {
        match c {
        68 => "the group has members that are not on the consumer protocol: stop its consumers first (NON_EMPTY_GROUP)"
            .to_string(),
        86 => format!(
            "members of the group still read {topic}: stop them or unsubscribe first (GROUP_SUBSCRIBED_TO_TOPIC)"
        ),
        c => err_name(c),
    }
    };
    if r.error_code != 0 {
        bail!("{}", why(r.error_code));
    }
    let mut n = 0;
    for p in r.topics.iter().flat_map(|t| &t.partitions) {
        if p.error_code != 0 {
            bail!("partition {}: {}", p.partition_index, why(p.error_code));
        }
        n += 1;
    }
    Ok(json!({ "deleted": n }))
}

/// Move a partition's replicas: `{"partition": 0, "replicas": [2, 3, 1]}` (the first broker is the
/// preferred leader; the replica count may not change), or `"replicas": null` to cancel a move in
/// progress. Kafka AlterPartitionReassignments, like `kafka-reassign-partitions.sh --execute`.
pub fn reassign_request(topic: &str, v: &Value) -> Result<AlterPartitionReassignmentsRequest> {
    use alter_partition_reassignments_request::{ReassignablePartition, ReassignableTopic};
    let p = v["partition"]
        .as_i64()
        .and_then(|p| i32::try_from(p).ok())
        .filter(|p| *p >= 0);
    let p = p.ok_or_else(|| anyhow::anyhow!("send the partition"))?;
    let replicas = match &v["replicas"] {
        Value::Null => None,
        Value::Array(a) => {
            let ids: Vec<i32> = a
                .iter()
                .filter_map(|x| x.as_i64().and_then(|x| i32::try_from(x).ok()))
                .collect();
            let mut uniq = ids.clone();
            uniq.sort_unstable();
            uniq.dedup();
            if ids.is_empty() || ids.len() != a.len() || uniq.len() != ids.len() {
                bail!("replicas must be distinct broker ids");
            }
            Some(ids.into_iter().map(BrokerId).collect())
        }
        _ => bail!("replicas must be a list of broker ids, or null to cancel"),
    };
    Ok(AlterPartitionReassignmentsRequest::default()
        .with_timeout_ms(10_000)
        .with_topics(vec![
            ReassignableTopic::default()
                .with_name(vayumq_client::topic_name(topic))
                .with_partitions(vec![
                    ReassignablePartition::default()
                        .with_partition_index(p)
                        .with_replicas(replicas),
                ]),
        ]))
}

pub fn reassign_result(r: &AlterPartitionReassignmentsResponse) -> Result<Value> {
    let msg = |c: i16, m: &Option<StrBytes>| {
        m.as_deref()
            .map(str::to_string)
            .unwrap_or_else(|| err_name(c))
    };
    if r.error_code != 0 {
        bail!("{}", msg(r.error_code, &r.error_message));
    }
    for p in r.responses.iter().flat_map(|t| &t.partitions) {
        if p.error_code != 0 {
            bail!("{}", msg(p.error_code, &p.error_message));
        }
    }
    Ok(json!({"ok": true}))
}

/// Moves in progress: `{"moves": [{"topic", "partition", "replicas", "adding", "removing"}]}`.
pub fn reassignments(r: &ListPartitionReassignmentsResponse) -> Result<Value> {
    if r.error_code != 0 {
        bail!(
            "{}",
            r.error_message
                .as_deref()
                .map(str::to_string)
                .unwrap_or_else(|| err_name(r.error_code))
        );
    }
    let ids = |v: &[BrokerId]| v.iter().map(|b| b.0).collect::<Vec<_>>();
    let moves: Vec<Value> = r
        .topics
        .iter()
        .flat_map(|t| {
            t.partitions.iter().map(move |p| {
                json!({"topic": t.name.as_str(), "partition": p.partition_index, "replicas": ids(&p.replicas),
                       "adding": ids(&p.adding_replicas), "removing": ids(&p.removing_replicas)})
            })
        })
        .collect();
    Ok(json!({ "moves": moves }))
}

pub fn config_row(c: describe_configs_response::DescribeConfigsResourceResult) -> Value {
    // ConfigSource: 1 topic override, 2 dynamic broker, 3 dynamic default broker, 4 static broker,
    // 5 default, 6 dynamic broker logger, 7 client metrics, 8 group.
    let source = match c.config_source {
        1 => "topic",
        2 => "broker (dynamic)",
        3 => "cluster default (dynamic)",
        4 => "broker config file",
        5 => "default",
        _ => "other",
    };
    json!({"name": c.name.to_string(), "value": if c.is_sensitive { None } else { c.value.map(|v| v.to_string()) },
           "default": c.config_source != 1 && c.config_source != 2, "source": source, "read_only": c.read_only,
           "sensitive": c.is_sensitive, "doc": c.documentation.map(|d| d.to_string())})
}

/// Which member owns which partitions, from a classic consumer-protocol assignment.
pub fn assignment(b: &Bytes) -> Vec<(String, Vec<i32>)> {
    use vayumq_client::kafka_protocol::protocol::Decodable;
    let mut buf = b.clone();
    if buf.len() < 2 {
        return vec![];
    }
    let v = i16::from_be_bytes([buf[0], buf[1]]);
    let _ = bytes::Buf::get_i16(&mut buf);
    match ConsumerProtocolAssignment::decode(&mut buf, v.clamp(0, 3)) {
        Ok(a) => a
            .assigned_partitions
            .into_iter()
            .map(|tp| (tp.topic.0.to_string(), tp.partitions))
            .collect(),
        Err(_) => vec![],
    }
}

/// Error codes as their Kafka names (with a plain-words hint for the common ones).
pub fn err_name(code: i16) -> String {
    let s = match code {
        3 => "UNKNOWN_TOPIC_OR_PARTITION: no such topic or partition",
        7 => "REQUEST_TIMED_OUT",
        15 => "COORDINATOR_NOT_AVAILABLE: the group coordinator is starting, try again",
        16 => "NOT_COORDINATOR: try again",
        25 => "UNKNOWN_MEMBER_ID: the group has active members; stop its consumers first",
        29 => "TOPIC_AUTHORIZATION_FAILED: this user may not do that on the topic (ACL)",
        30 => "GROUP_AUTHORIZATION_FAILED: this user may not do that on the group (ACL)",
        31 => "CLUSTER_AUTHORIZATION_FAILED: this user may not do that on the cluster (ACL)",
        35 => "UNSUPPORTED_VERSION",
        36 => "TOPIC_ALREADY_EXISTS",
        37 => "INVALID_PARTITIONS: a topic's partition count can only grow",
        38 => "INVALID_REPLICATION_FACTOR",
        40 => "INVALID_CONFIG",
        42 => "INVALID_REQUEST",
        54 => "SECURITY_DISABLED: the cluster has no authorizer, so ACLs are not enforced",
        69 => "GROUP_ID_NOT_FOUND",
        44 => "POLICY_VIOLATION",
        86 => "GROUP_SUBSCRIBED_TO_TOPIC: members of the group still read this topic",
        _ => "",
    };
    if s.is_empty() {
        format!("broker error {code}")
    } else {
        s.to_string()
    }
}

/// ACLs that apply to one topic: literal, prefixed and wildcard (pattern filter MATCH).
pub fn topic_acls_request(topic: &str) -> DescribeAclsRequest {
    describe_acls_request()
        .with_resource_type_filter(2)
        .with_resource_name_filter(Some(sb(topic)))
        .with_pattern_type_filter(2)
}

/// `acl_rows` with names instead of Kafka's codes.
pub fn acl_rows_named(r: &DescribeAclsResponse) -> Vec<Value> {
    let name = |list: &[(&str, i8)], code: &Value| {
        let c = code.as_i64().unwrap_or(0);
        list.iter()
            .find(|(_, x)| i64::from(*x) == c)
            .map_or(c.to_string(), |(n, _)| n.to_string())
    };
    acl_rows(r)
        .into_iter()
        .map(|mut a| {
            for (k, list) in [
                ("resource_type", RES),
                ("pattern", PAT),
                ("operation", OPS),
                ("permission", PERM),
            ] {
                a[k] = json!(name(list, &a[k]));
            }
            a
        })
        .collect()
}

// ---------------------------------------------------------------------------
// SCRAM users and client quotas

/// Kafka's minimum (ScramMechanism.minIterations); kafka-configs.sh uses 4096 too.
pub const SCRAM_ITERATIONS: i32 = 4096;

/// `{"name", "mechanism": "SCRAM-SHA-256"|"SCRAM-SHA-512", "password"}`: create the user or
/// change their password. The salted password is computed here (the password never goes on the
/// wire), as Kafka's AdminClient does.
pub fn scram_upsert_request(v: &Value) -> Result<AlterUserScramCredentialsRequest> {
    use vayumq_client::scram::{self, Mechanism};
    let name = v["name"].as_str().unwrap_or("").trim();
    if name.is_empty() {
        bail!("name the user");
    }
    let m = v["mechanism"].as_str().unwrap_or("SCRAM-SHA-512");
    let m = Mechanism::from_name(m)
        .with_context(|| format!("mechanism must be SCRAM-SHA-256 or SCRAM-SHA-512, not {m}"))?;
    let password = v["password"].as_str().unwrap_or("");
    if password.len() < 8 {
        bail!("the password needs at least 8 characters");
    }
    let salt = scram::random(32);
    let salted = scram::salted_password(m, password.as_bytes(), &salt, SCRAM_ITERATIONS as u32);
    Ok(
        AlterUserScramCredentialsRequest::default().with_upsertions(vec![
            alter_user_scram_credentials_request::ScramCredentialUpsertion::default()
                .with_name(sb(name))
                .with_mechanism(m.wire())
                .with_iterations(SCRAM_ITERATIONS)
                .with_salt(Bytes::from(salt))
                .with_salted_password(Bytes::from(salted)),
        ]),
    )
}

/// Delete one mechanism of a user.
pub fn scram_delete_request(name: &str, mechanism: i8) -> AlterUserScramCredentialsRequest {
    AlterUserScramCredentialsRequest::default().with_deletions(vec![
        alter_user_scram_credentials_request::ScramCredentialDeletion::default()
            .with_name(sb(name))
            .with_mechanism(mechanism),
    ])
}

pub fn scram_result(r: &AlterUserScramCredentialsResponse) -> Result<Value> {
    for x in &r.results {
        if x.error_code != 0 {
            bail!(
                "{}: {}",
                x.user.as_str(),
                x.error_message
                    .as_deref()
                    .map(str::to_string)
                    .unwrap_or_else(|| err_name(x.error_code))
            );
        }
    }
    Ok(json!({"ok": true}))
}

/// Every quota the cluster has (no filter, not strict), like `kafka-configs.sh --describe
/// --entity-type users --entity-type clients` without names.
pub fn describe_quotas_request() -> DescribeClientQuotasRequest {
    DescribeClientQuotasRequest::default()
        .with_components(vec![])
        .with_strict(false)
}

/// One row per entity: `{"entity": [{"type": "user", "name": "alice"}], "values": {"producer_byte_rate": 1048576.0}}`.
/// A null name is the default for that entity type.
pub fn quota_rows(r: &DescribeClientQuotasResponse) -> Result<Vec<Value>> {
    if r.error_code != 0 {
        bail!(
            "{}",
            r.error_message
                .as_deref()
                .map(str::to_string)
                .unwrap_or_else(|| err_name(r.error_code))
        );
    }
    Ok(r.entries
        .iter()
        .flatten()
        .map(|e| {
            let entity: Vec<Value> = e
                .entity
                .iter()
                .map(|x| json!({"type": x.entity_type.as_str(), "name": x.entity_name.as_ref().map(|n| n.as_str())}))
                .collect();
            let values: serde_json::Map<String, Value> = e
                .values
                .iter()
                .map(|v| (v.key.to_string(), json!(v.value)))
                .collect();
            json!({"entity": entity, "values": values})
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_records_and_reassign_bodies() {
        let parts = [0, 1, 2];
        assert_eq!(
            delete_records_spec(&json!({}), &parts).unwrap(),
            vec![(0, -1), (1, -1), (2, -1)]
        );
        assert_eq!(
            delete_records_spec(&json!({"partition": 1, "offset": 600}), &parts).unwrap(),
            vec![(1, 600)]
        );
        assert_eq!(
            delete_records_spec(&json!({"offset": 5}), &parts)
                .unwrap()
                .len(),
            3
        );
        for bad in [
            json!({"partition": 9}),
            json!({"offset": -2}),
            json!({"offset": "5"}),
            json!({"partition": "x"}),
        ] {
            assert!(delete_records_spec(&bad, &parts).is_err(), "{bad}");
        }
        let r = reassign_request("t", &json!({"partition": 0, "replicas": [2, 3]})).unwrap();
        let p = &r.topics[0].partitions[0];
        assert_eq!(
            p.replicas
                .as_ref()
                .unwrap()
                .iter()
                .map(|b| b.0)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert!(
            reassign_request("t", &json!({"partition": 0, "replicas": null}))
                .unwrap()
                .topics[0]
                .partitions[0]
                .replicas
                .is_none()
        );
        for bad in [
            json!({"replicas": [1]}),
            json!({"partition": 0, "replicas": [1, 1]}),
            json!({"partition": 0, "replicas": []}),
            json!({"partition": 0, "replicas": ["a"]}),
            json!({"partition": 0, "replicas": 3}),
        ] {
            assert!(reassign_request("t", &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn reset_planning_matches_kafka() {
        let t =
            |to: ResetTo, cur: Option<i64>, by: Option<i64>| reset_target(&to, cur, 10, 100, by);
        assert_eq!(t(ResetTo::Earliest, Some(50), None).unwrap(), 10);
        assert_eq!(t(ResetTo::Latest, Some(50), None).unwrap(), 100);
        assert_eq!(t(ResetTo::Offset(5), None, None).unwrap(), 10); // below log start: clamped
        assert_eq!(t(ResetTo::Offset(500), None, None).unwrap(), 100); // past the end: clamped
        assert_eq!(t(ResetTo::Offset(42), None, None).unwrap(), 42);
        assert_eq!(t(ResetTo::Shift(-20), Some(50), None).unwrap(), 30);
        assert_eq!(t(ResetTo::Shift(-200), Some(50), None).unwrap(), 10);
        assert!(t(ResetTo::Shift(1), None, None).is_err());
        assert_eq!(t(ResetTo::Time(0), Some(50), Some(70)).unwrap(), 70);
        assert_eq!(t(ResetTo::Time(0), Some(50), Some(-1)).unwrap(), 100); // no offset at that time: log end
        assert!(check_resettable("g", "Empty").is_ok());
        assert!(check_resettable("g", "Dead").is_ok());
        assert!(
            check_resettable("g", "Stable")
                .unwrap_err()
                .to_string()
                .contains("Stable")
        );
        assert_eq!(
            ResetTo::parse(&json!({"to": "shift", "by": "-5"})).unwrap(),
            ResetTo::Shift(-5)
        );
        assert_eq!(
            ResetTo::parse(&json!({"to": "time", "at": 123})).unwrap(),
            ResetTo::Time(123)
        );
        assert!(ResetTo::parse(&json!({"to": "offset"})).is_err());
        let row = plan_row("t", 0, Some(50), 10, 100, 30);
        assert_eq!(
            (
                row["lag_before"].as_i64(),
                row["lag_after"].as_i64(),
                row["moves"].as_i64()
            ),
            (Some(50), Some(70), Some(-20))
        );
    }

    #[test]
    fn scram_and_quota_bodies() {
        let r = scram_upsert_request(
            &json!({"name": "a", "mechanism": "SCRAM-SHA-512", "password": "12345678"}),
        )
        .unwrap();
        let u = &r.upsertions[0];
        assert_eq!(
            (u.mechanism, u.iterations, u.salted_password.len()),
            (2, 4096, 64)
        );
        for bad in [
            json!({"name": "a", "password": "short"}),
            json!({"name": "", "password": "12345678"}),
            json!({"name": "a", "mechanism": "PLAIN", "password": "12345678"}),
        ] {
            assert!(scram_upsert_request(&bad).is_err(), "{bad}");
        }
        use describe_client_quotas_response::{EntityData, EntryData, ValueData};
        let resp = DescribeClientQuotasResponse::default().with_entries(Some(vec![
            EntryData::default()
                .with_entity(vec![
                    EntityData::default()
                        .with_entity_type(sb("user"))
                        .with_entity_name(None),
                ])
                .with_values(vec![
                    ValueData::default()
                        .with_key(sb("producer_byte_rate"))
                        .with_value(1024.0),
                ]),
        ]));
        assert_eq!(
            quota_rows(&resp).unwrap(),
            vec![
                json!({"entity": [{"type": "user", "name": null}], "values": {"producer_byte_rate": 1024.0}})
            ]
        );
        assert!(quota_rows(&DescribeClientQuotasResponse::default().with_error_code(31)).is_err());
    }

    #[test]
    fn config_validation() {
        assert!(validate_config("retention.ms", "-1").is_ok());
        assert!(validate_config("retention.ms", "7d").is_err());
        assert!(validate_config("cleanup.policy", "compact,delete").is_ok());
        assert!(validate_config("cleanup.policy", "keep").is_err());
        assert!(validate_config("min.cleanable.dirty.ratio", "0.5").is_ok());
        assert!(validate_config("min.cleanable.dirty.ratio", "2").is_err());
        assert!(validate_config("segment.ms", "-5").is_err());
        assert!(validate_config("message.timestamp.type", "LogAppendTime").is_ok());
        assert!(validate_config("Bad Name", "1").is_err());
        assert!(validate_config("some.future.flag", "anything").is_ok());
    }

    #[test]
    fn cluster_kind() {
        assert_eq!(detect_kind(Some("vayumq")), "vayumq");
        assert_eq!(
            detect_kind(Some("redpanda.4f9c1a2e-0000-4a7e-9d1b-0123456789ab")),
            "redpanda"
        );
        assert_eq!(detect_kind(Some("MkU3OEVBNTcwNTJENDM2Qk")), "kafka");
        assert_eq!(detect_kind(None), "kafka");
        assert_eq!(kind_label("redpanda"), "Redpanda");
    }
}
