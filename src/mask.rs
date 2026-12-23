// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Data masking: applied on the server, so masked text never reaches the browser (or an export,
//! or a screenshot). Rules come from the config file. Same idea as Kafbat kafka-ui's DataMasking
//! and AKHQ's regex masking.

use anyhow::{Result, bail};
use bytes::Bytes;
use regex_automata::meta::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use vayumq_client::kafka_protocol::records::Record;

pub const MASK: &str = "••••";

#[derive(Clone, Default, Debug, PartialEq, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MaskRule {
    /// Regular expression; every match is replaced.
    pub pattern: String,
    /// JSON field name (any depth) or dot path whose value is replaced.
    pub field: String,
    /// Only topics matching this regular expression (empty = all).
    pub topic: String,
}

struct Rule {
    topic: Option<Regex>,
    pattern: Option<Regex>,
    field: Option<Vec<String>>,
}

#[derive(Default, Clone)]
pub struct Masker {
    rules: std::sync::Arc<Vec<Rule>>,
}

impl Masker {
    pub fn new(rules: &[MaskRule]) -> Result<Masker> {
        let re = |p: &str, what: &str| -> Result<Option<Regex>> {
            if p.is_empty() {
                return Ok(None);
            }
            Regex::builder()
                .configure(Regex::config().nfa_size_limit(Some(1 << 20)))
                .build(p)
                .map(Some)
                .map_err(|e| anyhow::anyhow!("{what} {p:?} is not a valid regular expression: {e}"))
        };
        let mut out = vec![];
        for r in rules {
            if r.pattern.is_empty() && r.field.is_empty() {
                bail!("a masking rule needs a pattern or a field");
            }
            out.push(Rule {
                topic: re(&r.topic, "topic pattern")?,
                pattern: re(&r.pattern, "pattern")?,
                field: (!r.field.is_empty()).then(|| {
                    r.field
                        .trim_start_matches("$.")
                        .split('.')
                        .map(str::to_string)
                        .collect()
                }),
            });
        }
        Ok(Masker {
            rules: std::sync::Arc::new(out),
        })
    }

    pub fn apply(&self, topic: &str, mut r: Record) -> Record {
        if self.rules.is_empty() {
            return r;
        }
        for rule in self
            .rules
            .iter()
            .filter(|x| x.topic.as_ref().is_none_or(|t| t.is_match(topic)))
        {
            if let Some(path) = &rule.field {
                r.value = r.value.map(|v| mask_field(v, path));
            }
            if let Some(re) = &rule.pattern {
                r.key = r.key.map(|b| mask_re(re, b));
                r.value = r.value.map(|b| mask_re(re, b));
                for v in r.headers.values_mut() {
                    *v = v.take().map(|b| mask_re(re, b));
                }
            }
        }
        r
    }

    /// The rules of `topic` on one value (a record value decoded with the registry).
    pub fn apply_value(&self, topic: &str, mut v: Bytes) -> Bytes {
        for rule in self
            .rules
            .iter()
            .filter(|x| x.topic.as_ref().is_none_or(|t| t.is_match(topic)))
        {
            if let Some(path) = &rule.field {
                v = mask_field(v, path);
            }
            if let Some(re) = &rule.pattern {
                v = mask_re(re, v);
            }
        }
        v
    }
}

fn mask_re(re: &Regex, b: Bytes) -> Bytes {
    let mut out = Vec::with_capacity(b.len());
    let mut at = 0;
    for m in re.find_iter(&b[..]) {
        if m.is_empty() {
            continue;
        }
        out.extend_from_slice(&b[at..m.start()]);
        out.extend_from_slice(MASK.as_bytes());
        at = m.end();
    }
    if at == 0 {
        return b;
    }
    out.extend_from_slice(&b[at..]);
    Bytes::from(out)
}

/// One name masks that field at any depth; a dot path (a.b.c) masks exactly that field.
/// Registry wire-format values (Avro, Protobuf) can't be searched for fields, so a field rule
/// hides them whole; the console decodes the unmasked bytes and masks the decoded JSON instead.
fn mask_field(b: Bytes, path: &[String]) -> Bytes {
    if b.len() > 5 && b[0] == 0 {
        return Bytes::from_static(MASK.as_bytes());
    }
    let Ok(mut v) = serde_json::from_slice::<Value>(&b) else {
        return b;
    };
    fn any_depth(v: &mut Value, name: &str) -> bool {
        match v {
            Value::Object(m) => {
                let mut hit = false;
                for (k, x) in m.iter_mut() {
                    if k == name {
                        *x = json!(MASK);
                        hit = true;
                    } else {
                        hit |= any_depth(x, name);
                    }
                }
                hit
            }
            Value::Array(a) => a.iter_mut().fold(false, |h, x| any_depth(x, name) | h),
            _ => false,
        }
    }
    let hit = if path.len() == 1 {
        any_depth(&mut v, &path[0])
    } else {
        let mut cur = Some(&mut v);
        for seg in path {
            cur = cur.and_then(|c| match c {
                Value::Array(a) => seg.parse::<usize>().ok().and_then(|i| a.get_mut(i)),
                o => o.get_mut(seg),
            });
        }
        cur.map(|c| *c = json!(MASK)).is_some()
    };
    if hit {
        Bytes::from(serde_json::to_vec(&v).unwrap_or_default())
    } else {
        b
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masking() {
        let m = Masker::new(&[
            MaskRule {
                pattern: r"\b\d{4}[ -]?\d{4}[ -]?\d{4}[ -]?\d{4}\b".into(),
                ..Default::default()
            },
            MaskRule {
                field: "email".into(),
                ..Default::default()
            },
            MaskRule {
                field: "card.cvv".into(),
                topic: "^payments$".into(),
                ..Default::default()
            },
        ])
        .unwrap();
        let r = |v: &str| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: vayumq_client::kafka_protocol::records::TimestampType::Creation,
            offset: 0,
            sequence: -1,
            timestamp: 0,
            key: Some(Bytes::from_static(b"4111 1111 1111 1111")),
            value: Some(Bytes::from(v.to_string())),
            headers: Default::default(),
        };
        let out = m.apply(
            "orders",
            r(r#"{"user": {"email": "a@b.in"}, "card": {"cvv": "123", "no": "4111-1111-1111-1111"}}"#),
        );
        let v: Value = serde_json::from_slice(out.value.as_deref().unwrap()).unwrap();
        assert_eq!(v["user"]["email"], MASK);
        assert_eq!(v["card"]["cvv"], "123"); // the cvv rule is for payments only
        assert_eq!(v["card"]["no"], MASK);
        assert_eq!(out.key.as_deref(), Some(MASK.as_bytes()));
        let out = m.apply("payments", r(r#"{"card": {"cvv": "123"}}"#));
        assert!(String::from_utf8_lossy(out.value.as_deref().unwrap()).contains(MASK));
        let plain = m.apply("t", r("no json, nothing to hide"));
        assert_eq!(
            plain.value.as_deref(),
            Some(&b"no json, nothing to hide"[..])
        );
        // Avro or Protobuf in the registry wire format: a field rule hides the whole value,
        // and apply_value masks the decoded JSON.
        let wire = m.apply("t", r("\0\0\0\0\x02secret avro bytes"));
        assert_eq!(wire.value.as_deref(), Some(MASK.as_bytes()));
        let decoded = m.apply_value("t", Bytes::from_static(br#"{"email":"a@b.in","n":1}"#));
        assert_eq!(
            &decoded[..],
            format!(r#"{{"email":"{MASK}","n":1}}"#).as_bytes()
        );
        assert!(Masker::new(&[MaskRule::default()]).is_err());
    }
}
