// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Who may do what, and how fast: access rules (ACLs), the SCRAM user list, and client quotas.

use std::net::IpAddr;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use vayumq_client::kafka_protocol::messages::*;
use vayumq_client::kafka_protocol::protocol::buf::{ByteBuf, ByteBufMut};
use vayumq_client::kafka_protocol::protocol::{
    Decodable, Encodable, HeaderVersion, Message, Request, VersionRange,
};

use super::cluster::{BOOTSTRAP, Cluster};
use super::ops::{self, OPS, PAT, PERM, RES, acl_code, err_name, sb};

/// The most rules one request may create or delete.
pub const MAX_RULES: usize = 500;

/// One access rule, exactly as the broker stores it.
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    pub resource_type: i8,
    pub name: String,
    pub pattern: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission: i8,
}

impl Rule {
    /// `{resource_type, name, pattern, principal, host, operation, permission}`, enums by name or
    /// Kafka's number. Nothing is trimmed: a delete must name the stored rule exactly.
    pub fn parse(v: &Value) -> Result<Rule> {
        let text = |k: &str| v[k].as_str().unwrap_or("").to_string();
        let or = |k: &str, names, default| {
            if v[k].is_null() {
                Ok(default)
            } else {
                acl_code(v, k, names)
            }
        };
        let resource_type = acl_code(v, "resource_type", RES)?;
        let r = Rule {
            resource_type,
            name: if resource_type == 4 {
                "kafka-cluster".into()
            } else {
                text("name")
            },
            pattern: or("pattern", PAT, 3)?,
            principal: text("principal"),
            host: Some(text("host"))
                .filter(|h| !h.is_empty())
                .unwrap_or("*".into()),
            operation: acl_code(v, "operation", OPS)?,
            permission: or("permission", PERM, 3)?,
        };
        if r.principal
            .split_once(':')
            .is_none_or(|(_, n)| n.is_empty())
        {
            bail!("the principal must look like User:alice");
        }
        if r.name.is_empty() {
            bail!("name the topic, group or transactional id (or * for all)");
        }
        Ok(r)
    }

    /// Mistakes a broker accepts in silence, and which then make a rule that never applies.
    pub fn check_new(&self) -> Result<()> {
        for s in [&self.principal, &self.name, &self.host] {
            if s.trim() != s || s.chars().any(char::is_control) {
                bail!("{s:?} has a space at an end or a control character in it");
            }
        }
        if self.pattern == 4 && self.name == "*" {
            bail!(
                "a prefix of * means names that begin with a star; for all names use the literal *"
            );
        }
        if self.resource_type == 4 && self.pattern != 3 {
            bail!("a rule on the cluster cannot use a prefix");
        }
        if !may_apply(self.resource_type, self.operation) {
            bail!(
                "{} does not exist for a {}, so this rule would do nothing",
                name_of(OPS, self.operation),
                name_of(RES, self.resource_type)
            );
        }
        let cidr = |h: &str| {
            h.split_once('/').is_some_and(|(ip, n)| {
                let max = match ip.parse() {
                    Ok(IpAddr::V4(_)) => 32,
                    Ok(IpAddr::V6(_)) => 128,
                    Err(_) => return false,
                };
                n.parse::<u8>().is_ok_and(|n| n <= max)
            })
        };
        if self.host != "*" && self.host.parse::<IpAddr>().is_err() && !cidr(&self.host) {
            bail!(
                "host must be * or an IP address, not {:?}: brokers compare addresses, not names",
                self.host
            );
        }
        Ok(())
    }

    /// For the audit log: one line whatever the names contain.
    pub fn describe(&self) -> String {
        format!(
            "{} {} {} on {} {}{} from {}",
            self.principal,
            name_of(PERM, self.permission),
            name_of(OPS, self.operation),
            name_of(RES, self.resource_type),
            self.name,
            if self.pattern == 4 { "*" } else { "" },
            self.host
        )
        .escape_debug()
        .to_string()
    }
}

fn name_of(names: &'static [(&str, i8)], code: i8) -> &'static str {
    names.iter().find(|x| x.1 == code).map_or("?", |x| x.0)
}

/// The operations each resource has (Kafka's AclEntry.supportedOperations, plus ALL).
fn may_apply(resource_type: i8, op: i8) -> bool {
    let ops: &[i8] = match resource_type {
        2 => &[3, 4, 5, 6, 7, 8, 10, 11],
        3 => &[3, 6, 8, 10, 11],
        4 => &[5, 7, 8, 9, 10, 11, 12],
        5 => &[4, 8, 15],
        6 => &[8],
        7 => &[13, 14],
        _ => &[],
    };
    op == 2 || ops.contains(&op)
}

/// What the broker said, with our words for refusals (the web layer turns those into a 403).
fn why(code: i16, message: Option<&str>) -> String {
    match message {
        Some(m) if !m.is_empty() && !(29..=31).contains(&code) => m.to_string(),
        _ => err_name(code),
    }
}

fn answer(code: i16, message: Option<&str>) -> Result<(), String> {
    if code == 0 {
        Ok(())
    } else {
        Err(why(code, message))
    }
}

fn create_request(rules: &[Rule]) -> CreateAclsRequest {
    CreateAclsRequest::default().with_creations(
        rules
            .iter()
            .map(|a| {
                create_acls_request::AclCreation::default()
                    .with_resource_type(a.resource_type)
                    .with_resource_name(sb(&a.name))
                    .with_resource_pattern_type(a.pattern)
                    .with_principal(sb(&a.principal))
                    .with_host(sb(&a.host))
                    .with_operation(a.operation)
                    .with_permission_type(a.permission)
            })
            .collect(),
    )
}

/// Filters that each match exactly one rule.
fn delete_request(rules: &[Rule]) -> DeleteAclsRequest {
    DeleteAclsRequest::default().with_filters(
        rules
            .iter()
            .map(|a| {
                delete_acls_request::DeleteAclsFilter::default()
                    .with_resource_type_filter(a.resource_type)
                    .with_resource_name_filter(Some(sb(&a.name)))
                    .with_pattern_type_filter(a.pattern)
                    .with_principal_filter(Some(sb(&a.principal)))
                    .with_host_filter(Some(sb(&a.host)))
                    .with_operation(a.operation)
                    .with_permission_type(a.permission)
            })
            .collect(),
    )
}

/// One result per rule, in the order sent: `{"results": [{"ok": true} | {"error": "..."}], "done": 3}`.
/// An error only when nothing at all was done.
fn report(sent: usize, results: Vec<Result<(), String>>) -> Result<Value> {
    if results.len() != sent {
        bail!(
            "the broker answered for {} of {sent} rules; reload the list to see what changed",
            results.len()
        );
    }
    let done = results.iter().filter(|r| r.is_ok()).count();
    if done == 0
        && let Some(Err(e)) = results.first()
    {
        bail!("{e}");
    }
    let results: Vec<Value> = results
        .into_iter()
        .map(|r| match r {
            Ok(()) => json!({"ok": true}),
            Err(e) => json!({"error": e}),
        })
        .collect();
    Ok(json!({"results": results, "done": done}))
}

// ---------------------------------------------------------------------------
// Client quotas

/// A change to the quotas of one entity: a user, a client id, both, or a default (no name).
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaChange {
    pub entity: Vec<(String, Option<String>)>,
    /// None removes the limit.
    pub values: Vec<(String, Option<f64>)>,
}

impl QuotaChange {
    /// `{"entity": [{"type": "user", "name": "alice" | null}], "set": {"producer_byte_rate": 1e6},
    /// "remove": ["consumer_byte_rate"]}`
    pub fn parse(v: &Value) -> Result<QuotaChange> {
        let mut entity: Vec<(String, Option<String>)> = vec![];
        for e in v["entity"].as_array().into_iter().flatten() {
            let t = e["type"].as_str().unwrap_or("");
            if !["user", "client-id", "client-id-prefix", "ip"].contains(&t) {
                bail!("a quota is for a user, a client-id or both, not {t:?}");
            }
            let name = match &e["name"] {
                Value::Null => None,
                Value::String(s)
                    if !s.is_empty() && s.trim() == s && !s.chars().any(char::is_control) =>
                {
                    Some(s.clone())
                }
                _ => bail!("name the {t}, or send null for the default"),
            };
            entity.push((t.into(), name));
        }
        let users = entity.iter().filter(|e| e.0 == "user").count();
        let ok = match entity.len() {
            1 => true,
            2 => users == 1 && entity.iter().all(|e| e.0 != "ip"),
            _ => false,
        };
        if !ok {
            bail!("a quota is for one user, one client-id, or one of each");
        }
        let mut values: Vec<(String, Option<f64>)> = vec![];
        for (k, x) in v["set"].as_object().into_iter().flatten() {
            let n = x
                .as_f64()
                .filter(|n| n.is_finite() && *n > 0.0)
                .with_context(|| format!("{k} must be a number above 0"))?;
            // Redpanda cuts a fraction off in silence: a rate of 0.5 would become 0.
            if k != "request_percentage" && (n.fract() != 0.0 || n > 9e15) {
                bail!("{k} must be a whole number per second");
            }
            values.push((k.clone(), Some(n)));
        }
        for k in v["remove"].as_array().into_iter().flatten() {
            let k = k.as_str().context("remove lists quota names")?;
            if values.iter().any(|x| x.0 == k) {
                bail!("{k} is both set and removed");
            }
            values.push((k.into(), None));
        }
        if values.is_empty() {
            bail!("no limit to set or remove");
        }
        Ok(QuotaChange { entity, values })
    }

    pub fn action(&self) -> &'static str {
        if self.values.iter().any(|v| v.1.is_some()) {
            "quota.set"
        } else {
            "quota.delete"
        }
    }

    /// For the audit log.
    pub fn describe(&self) -> String {
        let who = self
            .entity
            .iter()
            .map(|(t, n)| format!("{t}={}", n.as_deref().unwrap_or("<default>")));
        let what = self.values.iter().map(|(k, v)| match v {
            Some(v) => format!("{k}={v}"),
            None => format!("{k} removed"),
        });
        format!(
            "{} {}",
            who.collect::<Vec<_>>().join(","),
            what.collect::<Vec<_>>().join(" ")
        )
        .escape_debug()
        .to_string()
    }

    fn entry(&self) -> alter_client_quotas_request::EntryData {
        use alter_client_quotas_request::{EntityData, EntryData, OpData};
        EntryData::default()
            .with_entity(
                self.entity
                    .iter()
                    .map(|(t, n)| {
                        EntityData::default()
                            .with_entity_type(sb(t))
                            .with_entity_name(n.as_deref().map(sb))
                    })
                    .collect(),
            )
            .with_ops(
                self.values
                    .iter()
                    .map(|(k, v)| {
                        OpData::default()
                            .with_key(sb(k))
                            .with_value(v.unwrap_or(0.0))
                            .with_remove(v.is_none())
                    })
                    .collect(),
            )
    }
}

/// AlterClientQuotas on a connection of vayumq-client 0.6.0, which only sends the APIs in its own
/// list, and that has DescribeClientQuotas but not this one. It goes out as Describe (Kafka added
/// both together, with the same versions and headers), with the API key in the frame corrected.
// ponytail: once vayumq-client lists AlterClientQuotas, delete this and send the request itself.
#[derive(Debug, Clone, PartialEq)]
struct AlterQuotas(AlterClientQuotasRequest);

impl Message for AlterQuotas {
    const VERSIONS: VersionRange = AlterClientQuotasRequest::VERSIONS;
    const DEPRECATED_VERSIONS: Option<VersionRange> = None;
}
impl HeaderVersion for AlterQuotas {
    fn header_version(version: i16) -> i16 {
        AlterClientQuotasRequest::header_version(version)
    }
}
impl Encodable for AlterQuotas {
    fn encode<B: ByteBufMut>(&self, buf: &mut B, version: i16) -> Result<()> {
        // The frame so far: 4 bytes of length, then the header, which starts with the API key.
        let key = buf.range(4..6);
        if key != Self::KEY.to_be_bytes() {
            bail!("unexpected request frame");
        }
        key.copy_from_slice(&AlterClientQuotasRequest::KEY.to_be_bytes());
        self.0.encode(buf, version)
    }
    fn compute_size(&self, version: i16) -> Result<usize> {
        self.0.compute_size(version)
    }
}
impl Decodable for AlterQuotas {
    fn decode<B: ByteBuf>(buf: &mut B, version: i16) -> Result<Self> {
        AlterClientQuotasRequest::decode(buf, version).map(AlterQuotas)
    }
}
impl Request for AlterQuotas {
    const KEY: i16 = DescribeClientQuotasRequest::KEY;
    type Response = AlterClientQuotasResponse;
}

impl Cluster {
    /// Every rule. `enforced: false` when the cluster has no authorizer.
    pub async fn acls(&self) -> Result<Value> {
        let r = self.call(BOOTSTRAP, ops::describe_acls_request()).await?;
        let acls = ops::acl_rows(&r);
        let error = (!matches!(r.error_code, 0 | 54))
            .then(|| why(r.error_code, r.error_message.as_deref()));
        Ok(
            json!({"authorizer": r.error_code == 0, "acl_error": error, "acl_total": acls.len(), "acls": acls}),
        )
    }

    /// SCRAM users, or why they cannot be listed.
    pub async fn users(&self) -> Result<Value> {
        self.meta().await?; // connects, which fills the list of APIs
        if !self.supports(ApiKey::DescribeUserScramCredentials) {
            return Ok(
                json!({"users": [], "user_error": "this cluster does not list SCRAM users"}),
            );
        }
        let r = self
            .call(
                BOOTSTRAP,
                DescribeUserScramCredentialsRequest::default().with_users(None),
            )
            .await?;
        if r.error_code != 0 {
            let e = why(r.error_code, r.error_message.as_deref());
            return Ok(json!({"users": [], "user_error": e}));
        }
        let users: Vec<Value> = r
            .results
            .iter()
            .filter(|x| x.error_code == 0)
            .map(|x| {
                let mechanisms: Vec<Value> = x
                    .credential_infos
                    .iter()
                    .map(|c| {
                        let m = if c.mechanism == 1 {
                            "SCRAM-SHA-256"
                        } else {
                            "SCRAM-SHA-512"
                        };
                        json!({"mechanism": m, "iterations": c.iterations})
                    })
                    .collect();
                json!({"name": x.user.as_str(), "mechanisms": mechanisms})
            })
            .collect();
        Ok(json!({"users": users, "user_error": null}))
    }

    pub async fn create_acls(&self, rules: &[Rule]) -> Result<Value> {
        let r = self
            .call(self.controller().await, create_request(rules))
            .await?;
        let results = r
            .results
            .iter()
            .map(|x| answer(x.error_code, x.error_message.as_deref()));
        report(rules.len(), results.collect())
    }

    pub async fn delete_acls(&self, rules: &[Rule]) -> Result<Value> {
        let r = self
            .call(self.controller().await, delete_request(rules))
            .await?;
        let results = r.filter_results.iter().map(|x| {
            answer(x.error_code, x.error_message.as_deref())?;
            if x.matching_acls.is_empty() {
                return Err("no such rule: it was already gone".to_string());
            }
            match x.matching_acls.iter().find(|m| m.error_code != 0) {
                Some(m) => Err(why(m.error_code, m.error_message.as_deref())),
                None => Ok(()),
            }
        });
        report(rules.len(), results.collect())
    }

    async fn alter_quotas(
        &self,
        changes: &[QuotaChange],
        validate_only: bool,
    ) -> Result<Vec<Result<(), String>>> {
        self.meta().await?; // connects, which fills the list of APIs
        if !self.supports(ApiKey::DescribeClientQuotas) {
            bail!("this cluster does not support client quotas");
        }
        let entries = changes.iter().map(QuotaChange::entry).collect();
        let req = AlterClientQuotasRequest::default()
            .with_entries(entries)
            .with_validate_only(validate_only);
        let r = self.call(self.controller().await, AlterQuotas(req)).await?;
        if r.entries.len() != changes.len() {
            bail!("the broker did not answer for every quota; reload the list");
        }
        // Answers may come in another order, so find each one by its entity.
        changes
            .iter()
            .map(|c| {
                r.entries
                    .iter()
                    .find(|e| {
                        c.entity.iter().all(|(t, n)| {
                            e.entity.iter().any(|x| {
                                x.entity_type.as_str() == t
                                    && x.entity_name.as_deref() == n.as_deref()
                            })
                        }) && e.entity.len() == c.entity.len()
                    })
                    .map(|e| answer(e.error_code, e.error_message.as_deref()))
                    .ok_or_else(|| anyhow!("the broker did not answer for {}", c.describe()))
            })
            .collect()
    }

    /// Err(reason) when the broker refuses the change; nothing is changed then.
    pub async fn check_quota(&self, c: &QuotaChange) -> Result<Result<(), String>> {
        Ok(self
            .alter_quotas(std::slice::from_ref(c), true)
            .await?
            .remove(0))
    }

    pub async fn alter_quota(&self, c: &QuotaChange) -> Result<Value> {
        self.alter_quotas(std::slice::from_ref(c), false)
            .await?
            .remove(0)
            .map_err(|e| anyhow!(e))?;
        Ok(json!({"ok": true}))
    }

    /// What this broker accepts, found by asking it to validate (not make) one quota of each kind:
    /// `{"keys": [...], "user": true, "both": true, "error": null}`.
    pub async fn quota_options(&self) -> Result<Value> {
        let probe = |name: &str, entity: &[&str], key: &str| QuotaChange {
            entity: entity
                .iter()
                .map(|t| (t.to_string(), Some(format!("vayu-console-check-{name}"))))
                .collect(),
            values: vec![(key.into(), Some(1.0))],
        };
        const KEYS: [&str; 4] = [
            "producer_byte_rate",
            "consumer_byte_rate",
            "request_percentage",
            "controller_mutation_rate",
        ];
        let mut probes: Vec<QuotaChange> =
            KEYS.iter().map(|k| probe(k, &["client-id"], k)).collect();
        probes.push(probe("user", &["user"], KEYS[0]));
        probes.push(probe("both", &["user", "client-id"], KEYS[0]));
        let r = self.alter_quotas(&probes, true).await?;
        let keys: Vec<&str> = KEYS
            .into_iter()
            .zip(&r)
            .filter(|(_, r)| r.is_ok())
            .map(|(k, _)| k)
            .collect();
        let error = keys.is_empty().then(|| r[0].clone().err());
        Ok(json!({"keys": keys, "user": r[4].is_ok(), "both": r[5].is_ok(), "error": error}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    fn rule(patch: Value) -> Result<Rule> {
        let mut v = json!({"resource_type": "topic", "name": "orders.", "pattern": "prefixed",
                           "principal": "User:a", "host": "*", "operation": "read", "permission": "allow"});
        for (k, x) in patch.as_object().unwrap() {
            v[k] = x.clone();
        }
        let r = Rule::parse(&v)?;
        r.check_new()?;
        Ok(r)
    }

    #[test]
    fn rules_are_checked_before_any_is_made() {
        for ok in [
            json!({}),
            json!({"operation": 3, "permission": 2, "pattern": 3, "name": "*"}),
            json!({"host": "10.1.2.3"}),
            json!({"host": "2001:db8::/32"}),
            json!({"resource_type": "cluster", "name": "", "pattern": null, "operation": "idempotent write"}),
            json!({"principal": "User:CN=alice,O=Acme"}),
            json!({"resource_type": "transactional id", "operation": "write"}),
        ] {
            rule(ok.clone()).unwrap_or_else(|e| panic!("{ok}: {e}"));
        }
        for bad in [
            json!({"principal": "alice"}),
            json!({"principal": "User:"}),
            json!({"principal": "User:a "}),
            json!({"name": ""}),
            json!({"name": "a\nb"}),
            json!({"name": "*"}), // a prefix
            json!({"host": "app-1.example.com"}),
            json!({"host": "10.0.0.0/33"}),
            json!({"operation": 259}), // 3 once cut to a byte
            json!({"operation": 1}),   // "any" is for filters
            json!({"resource_type": "group", "operation": "write"}),
            json!({"resource_type": "cluster", "operation": "read"}),
            json!({"permission": "maybe"}),
        ] {
            assert!(rule(bad.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_delete_names_the_stored_rule_exactly() {
        let v = json!({"resource_type": 3, "name": " g ", "pattern": 3, "principal": "User:a ",
                       "host": "app-1", "operation": 4, "permission": 3});
        let r = Rule::parse(&v).unwrap();
        let f = &delete_request(&[r]).filters[0];
        assert_eq!(f.resource_name_filter.as_deref(), Some(" g "));
        assert_eq!(f.principal_filter.as_deref(), Some("User:a "));
        assert_eq!((f.operation, f.pattern_type_filter), (4, 3));
    }

    #[test]
    fn a_partly_refused_batch_says_which() {
        let no = || Err("no".to_string());
        let v = report(3, vec![Ok(()), no(), Ok(())]).unwrap();
        assert_eq!(v["done"], 2);
        assert_eq!(v["results"][1], json!({"error": "no"}));
        assert!(report(2, vec![no(), no()]).is_err());
        assert!(report(2, vec![Ok(())]).is_err());
        // Refusals keep the name the web layer looks for, whatever the broker's own words.
        assert!(why(31, Some("Cluster authorization failed.")).contains("AUTHORIZATION_FAILED"));
    }

    #[test]
    fn audit_lines_cannot_be_forged() {
        let r = Rule::parse(&json!({"resource_type": 2, "name": "a\nconsole audit: x", "principal": "User:a", "operation": 3})).unwrap();
        assert!(!r.describe().contains('\n'));
    }

    #[test]
    fn quota_changes() {
        let user = json!([{"type": "user", "name": "a"}]);
        let c = QuotaChange::parse(&json!({"entity": [{"type": "user", "name": null}, {"type": "client-id", "name": "x"}],
                                           "set": {"producer_byte_rate": 1000}, "remove": ["consumer_byte_rate"]})).unwrap();
        assert_eq!(c.action(), "quota.set");
        let e = c.entry();
        assert!(e.entity[0].entity_name.is_none());
        assert_eq!((e.ops[0].value, e.ops[0].remove), (1000.0, false));
        assert!(e.ops[1].remove);
        let c =
            QuotaChange::parse(&json!({"entity": user, "remove": ["request_percentage"]})).unwrap();
        assert_eq!(c.action(), "quota.delete");
        for bad in [
            json!({"entity": [], "set": {"producer_byte_rate": 1}}),
            json!({"entity": user}),
            json!({"entity": user, "set": {"producer_byte_rate": 0}}),
            json!({"entity": user, "set": {"producer_byte_rate": -5}}),
            json!({"entity": user, "set": {"producer_byte_rate": 1.5}}),
            json!({"entity": user, "set": {"producer_byte_rate": "1"}}),
            json!({"entity": user, "set": {"controller_mutation_rate": 0.5}}),
            json!({"entity": user, "set": {"a": 1}, "remove": ["a"]}),
            json!({"entity": [{"type": "user", "name": ""}], "set": {"producer_byte_rate": 1}}),
            json!({"entity": [{"type": "user"}, {"type": "user", "name": "b"}], "set": {"producer_byte_rate": 1}}),
            json!({"entity": [{"type": "user"}, {"type": "ip"}], "set": {"producer_byte_rate": 1}}),
        ] {
            assert!(QuotaChange::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_quota_request_goes_out_under_its_own_key() {
        let mut buf = BytesMut::from(&[0u8, 0, 0, 0, 0, 48, 0, 1][..]);
        let req = AlterClientQuotasRequest::default().with_validate_only(true);
        AlterQuotas(req.clone()).encode(&mut buf, 1).unwrap();
        assert_eq!(buf[4..8], [0, 49, 0, 1]);
        let mut body = BytesMut::new();
        req.encode(&mut body, 1).unwrap();
        assert_eq!(buf[8..], body[..]);
        let mut other = BytesMut::from(&[0u8; 8][..]);
        assert!(AlterQuotas(req).encode(&mut other, 1).is_err());
    }
}
