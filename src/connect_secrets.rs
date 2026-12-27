// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Secrets in connector configs, error traces and offsets. The browser only ever gets the text
//! `show` and `scrub` return, with `MASK` in place of a secret. `resolve` puts the stored value
//! back on save, and only for a key whose text is exactly what the browser was given for it.
//!
//! When in doubt, hide: a value hidden without need can still be replaced, a shown one is out.

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::sync::LazyLock;

use regex_automata::meta::Regex;

pub use crate::mask::MASK;

pub type Conf = BTreeMap<String, String>;

/// What the plugins behind a config say about its keys.
#[derive(Debug, Clone)]
pub enum Defs {
    /// The keys declared as PASSWORD.
    Passwords(HashSet<String>),
    /// The worker could not say, so only the keys in `PLAIN` are shown.
    Unknown,
}

/// Connect's own keys, shown even when the plugin is unknown.
const PLAIN: &[&str] = &[
    "name",
    "connector.class",
    "connector.plugin.version",
    "tasks.max",
    "topics",
    "topics.regex",
    "topic.prefix",
    "transforms",
    "predicates",
    "key.converter",
    "value.converter",
    "header.converter",
];

/// In a key, lower-cased and with only letters and digits kept.
const SECRET_NAMES: &[&str] = &[
    "password",
    "passwd",
    "passphrase",
    "pwd",
    "secret",
    "token",
    "credential",
    "jaas",
    "privatekey",
    "apikey",
    "accesskey",
    "accountkey",
    "sharedkey",
    "masterkey",
    "encryptionkey",
    "signingkey",
    "sslkey",
    "keystorekey",
    "userinfo",
    "authorization",
];

pub fn secret_name(key: &str) -> bool {
    let k = key.to_lowercase();
    let joined: String = k.chars().filter(char::is_ascii_alphanumeric).collect();
    SECRET_NAMES.iter().any(|n| joined.contains(n))
        || k.split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| matches!(w, "pass" | "pw"))
}

/// `${file:/run/db.properties:password}`: a pointer the worker resolves, not the secret.
fn is_reference(v: &str) -> bool {
    static RE: LazyLock<Regex> = LazyLock::new(|| re(r"^\$\{[A-Za-z0-9_-]+:[^{}]+\}$"));
    RE.is_match(v)
}

pub fn has_reference(v: &str) -> bool {
    v.contains("${")
}

fn re(p: &str) -> Regex {
    Regex::new(p).expect("invariant: constant pattern")
}

/// Every group of every match is a secret.
fn patterns(value_end: &str) -> Vec<Regex> {
    let word = r"(?:password|passwd|passphrase|pwd|\bpass\b|\bpw\b|secret|token|credential|signature|user[_.-]?info|(?:api|access|account|private|shared|master|encryption|signing|ssl)[_.-]?key)";
    [
        r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(.+?)(?:-----END|$)".to_string(),
        // scheme://user:PASSWORD@host, up to the last @ since passwords hold @ and / unescaped.
        r#"://[^\s/:@"']*:([^\s"'<>]+)@"#.into(),
        // https://TOKEN@host
        r#"(?i)https?://([^\s/:@"']+)@"#.into(),
        // jdbc:oracle:thin:user/PASSWORD@host
        r#"(?i)jdbc:oracle:\w+:[^\s/@:]+/([^\s"']+)@"#.into(),
        r#"(?i)authorization[\\"']*\s*[=:]\s*[\\"']*([^"'\\\r\n]+)"#.into(),
        r"(?i)\bbearer\s+([A-Za-z0-9._~+/=-]{8,})".into(),
        r#"(?i)[?&;]sig=([^&;\s"']+)"#.into(),
        // SQL: CREATE USER x PASSWORD 'y', IDENTIFIED BY 'y'
        r#"(?i)(?:password|identified\s+by)\s+(?:'([^']+)'|"([^"]+)")"#.into(),
        // password=..., "secret": "...", AccountKey=...
        format!(
            r#"(?i){word}[\w.\-]*[\\"']*\s*[=:]\s*(?:\\"(.*?)\\"|"((?:\\.|[^"\\])*)"|'((?:\\.|[^'\\])*)'|\{{([^}}]*)\}}|({value_end}))"#
        ),
    ]
    .iter()
    .map(|p| re(p))
    .collect()
}

/// In a config value a password may hold spaces (`Password=my pass;`), so it runs to the separator.
static IN_VALUE: LazyLock<Vec<Regex>> = LazyLock::new(|| patterns(r"[^\s&;][^&;\r\n]*"));
/// In running text it ends at a space, or the rest of the sentence would go with it.
static IN_TEXT: LazyLock<Vec<Regex>> = LazyLock::new(|| patterns(r"[^\s&;]+"));

/// Where the secrets are in `s`: sorted, not overlapping.
fn spans(s: &str, pats: &[Regex]) -> Vec<Range<usize>> {
    static REF: LazyLock<Regex> = LazyLock::new(|| re(r"\$\{[A-Za-z0-9_-]+:[^{}]+\}"));
    let refs: Vec<Range<usize>> = REF.find_iter(s).map(|m| m.range()).collect();
    let mut out: Vec<Range<usize>> = vec![];
    for p in pats {
        for c in p.captures_iter(s) {
            for g in (1..c.group_len()).filter_map(|i| c.get_group(i)) {
                let r = g.start..g.end;
                // `TokenReader.java:57` is a line number.
                let line = s[..r.start].ends_with(".java:");
                if !r.is_empty()
                    && !line
                    && !refs.iter().any(|x| x.start <= r.start && r.end <= x.end)
                {
                    out.push(r);
                }
            }
        }
    }
    out.sort_by_key(|r| r.start);
    out.dedup_by(|b, a| {
        let overlap = b.start <= a.end;
        if overlap {
            a.end = a.end.max(b.end);
        }
        overlap
    });
    out
}

fn mask(s: &str, spans: &[Range<usize>]) -> String {
    let mut out = String::with_capacity(s.len());
    let mut at = 0;
    for r in spans {
        out.push_str(&s[at..r.start]);
        out.push_str(MASK);
        at = r.end;
    }
    out.push_str(&s[at..]);
    out
}

/// The whole value is a secret.
fn whole(key: &str, value: &str, defs: &Defs) -> bool {
    if value.is_empty() || is_reference(value) {
        return false;
    }
    secret_name(key)
        || match defs {
            Defs::Passwords(p) => p.contains(key),
            Defs::Unknown => {
                !(PLAIN.contains(&key)
                    || ((key.starts_with("transforms.") || key.starts_with("predicates."))
                        && key.ends_with(".type")))
            }
        }
}

/// The value as the browser may see it.
pub fn show(key: &str, value: &str, defs: &Defs) -> String {
    if whole(key, value, defs) {
        MASK.to_string()
    } else {
        mask(value, &spans(value, &IN_VALUE))
    }
}

pub fn show_all(conf: &Conf, defs: &Defs) -> Conf {
    conf.iter()
        .map(|(k, v)| (k.clone(), show(k, v, defs)))
        .collect()
}

/// Every secret text in `conf`, longest first, to take out of traces and errors.
pub fn literals(conf: &Conf, defs: &Defs) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for (k, v) in conf {
        if whole(k, v, defs) {
            out.push(v.clone());
            // user:password
            out.extend(v.split_once(':').map(|(_, p)| p.to_string()));
        }
        out.extend(spans(v, &IN_VALUE).into_iter().map(|r| v[r].to_string()));
    }
    let decoded: Vec<String> = out.iter().map(|s| crate::api_schemas::decode(s)).collect();
    out.extend(decoded);
    // One or two characters are no secret, and would blank out the whole text.
    out.retain(|s| s.chars().count() > 2 && s != MASK);
    out.sort_by(|a, b| b.len().cmp(&a.len()).then(a.cmp(b)));
    out.dedup();
    out
}

/// Free text from the worker (trace, error, offset) without `secrets` or anything that looks like one.
pub fn scrub(text: &str, secrets: &[String]) -> String {
    let mut t = text.to_string();
    for s in secrets {
        if t.contains(s.as_str()) {
            t = t.replace(s.as_str(), MASK);
        }
    }
    mask(&t, &spans(&t, &IN_TEXT))
}

/// The config to send to the worker for what the browser `sent`: a key left exactly as shown
/// keeps its stored value; hidden text anywhere else is refused. `after`, the plugins of the new
/// config, must still hide what is kept: another connector class or transform may not.
pub fn resolve(sent: &Conf, stored: &Conf, before: &Defs, after: &Defs) -> Result<Conf, String> {
    let mut out = Conf::new();
    for (k, v) in sent {
        if !v.contains(MASK) {
            out.insert(k.clone(), v.clone());
            continue;
        }
        let kept = stored
            .get(k)
            .filter(|s| show(k, s, before) == *v && show(k, s, after) == *v);
        match kept {
            Some(s) => out.insert(k.clone(), s.clone()),
            None => {
                return Err(format!(
                    "{k} still has hidden text ({MASK}) in it. Type the full value, with the password"
                ));
            }
        };
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known(p: &[&str]) -> Defs {
        Defs::Passwords(p.iter().map(|s| s.to_string()).collect())
    }
    fn conf(kv: &[(&str, &str)]) -> Conf {
        kv.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn secret_keys() {
        for k in [
            "database.password",
            "producer.override.sasl.jaas.config",
            "value.converter.basic.auth.user.info",
            "key.converter.schema.registry.basic.auth.user.info",
            "schema.history.internal.producer.ssl.keystore.password",
            "consumer.override.ssl.key.password",
            "aws.secret.access.key",
            "aws.access.key.id",
            "AWS_SECRET_ACCESS_KEY",
            "azure.storage.account.key",
            "gcs.credentials.json",
            "snowflake.private.key",
            "snowflake.private.key.passphrase",
            "connection.apiKey",
            "http.authorization.header",
            "oauth2.client.secret",
            "github.access.token",
            "db.pass",
            "mail.pw",
            "DB_PWD",
            "transforms.enc.secret",
        ] {
            assert!(secret_name(k), "{k}");
            assert_eq!(show(k, "s3cr3t", &known(&[])), MASK, "{k}");
        }
        for k in [
            "database.user",
            "database.hostname",
            "key.converter",
            "message.key.columns",
            "tasks.max",
            "topics",
            "ssl.truststore.location",
            "pk.mode",
            "tombstones.on.delete",
            "bypass.checks",
            "compass.mode",
        ] {
            assert!(!secret_name(k), "{k}");
            assert_eq!(show(k, "plain", &known(&[])), "plain", "{k}");
        }
        // Only the plugin knows that this one is a password.
        assert_eq!(show("license", "abc", &known(&["license"])), MASK);
        assert_eq!(show("license", "abc", &known(&[])), "abc");
        assert_eq!(show("database.password", "", &known(&[])), "");
    }

    #[test]
    fn unknown_plugin_hides_everything_but_the_basics() {
        assert_eq!(show("weird", "abc", &Defs::Unknown), MASK);
        assert_eq!(show("topics", "a,b", &Defs::Unknown), "a,b");
        assert_eq!(show("transforms.a.type", "X", &Defs::Unknown), "X");
        assert_eq!(show("transforms.a.x", "X", &Defs::Unknown), MASK);
        assert_eq!(show("weird", "${env:A}", &Defs::Unknown), "${env:A}");
    }

    #[test]
    fn references_are_shown() {
        for v in [
            "${file:/opt/db.properties:password}",
            "${env:DB_PASSWORD}",
            "${secretManager:prod/db:pw}",
        ] {
            assert_eq!(
                show("database.password", v, &known(&["database.password"])),
                v
            );
        }
        assert_eq!(
            show("u", "x://u:${env:P}@h", &known(&[])),
            "x://u:${env:P}@h"
        );
        assert_eq!(show("u", "x://u:${env:P}z@h", &known(&[])), "x://u:••••@h");
        let url = "jdbc:postgresql://h/x?user=u&password=${file:/a.properties:pw}&ssl=true";
        assert_eq!(show("connection.url", url, &known(&[])), url);
        // A reference with a secret next to it is not just a reference.
        for v in [
            "${env:A}hunter2",
            "x${env:A}",
            "${env:A}${env:B}x",
            "${}",
            "$x",
        ] {
            assert_eq!(show("database.password", v, &known(&[])), MASK, "{v}");
        }
    }

    #[test]
    fn secrets_inside_values() {
        for (v, want) in [
            (
                "postgresql://bob:hunter2@h:5432/x",
                "postgresql://bob:••••@h:5432/x",
            ),
            (
                "mongodb://u:p@ss/w:rd@h1,h2/db?x=1",
                "mongodb://u:••••@h1,h2/db?x=1",
            ),
            ("redis://:hunter2@h", "redis://:••••@h"),
            (
                "https://ghp_abcdef@github.com/x",
                "https://••••@github.com/x",
            ),
            (
                "jdbc:postgresql://h/x?user=bob&password=hunter2&ssl=true",
                "jdbc:postgresql://h/x?user=bob&password=••••&ssl=true",
            ),
            (
                "jdbc:sqlserver://h;user=sa;password=my pass,1;encrypt=true",
                "jdbc:sqlserver://h;user=sa;password=••••;encrypt=true",
            ),
            (
                "jdbc:sqlserver://h;password={a;b};x=1",
                "jdbc:sqlserver://h;password={••••};x=1",
            ),
            (
                "jdbc:oracle:thin:scott/tiger@//h:1521/x",
                "jdbc:oracle:thin:scott/••••@//h:1521/x",
            ),
            (
                "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=Zm9v==;EndpointSuffix=x",
                "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=••••;EndpointSuffix=x",
            ),
            (
                "Endpoint=sb://x/;SharedAccessKeyName=r;SharedAccessKey=abc=",
                "Endpoint=sb://x/;SharedAccessKeyName=••••;SharedAccessKey=••••",
            ),
            (
                "https://a.blob/x?sv=1&sig=abc%3D",
                "https://a.blob/x?sv=1&sig=••••",
            ),
            ("Authorization:Bearer abc.def", "Authorization:••••"),
            (
                r#"{"user":"a","password":"b c","n":1}"#,
                r#"{"user":"a","password":"••••","n":1}"#,
            ),
            (
                r#"{\"password\":\"b c\",\"n\":1}"#,
                r#"{\"password\":\"••••\",\"n\":1}"#,
            ),
            (
                "ALTER USER x PASSWORD 'abc'",
                "ALTER USER x PASSWORD '••••'",
            ),
            (
                "-----BEGIN PRIVATE KEY-----\nMIIabc\n-----END PRIVATE KEY-----",
                "-----BEGIN PRIVATE KEY-----••••-----END PRIVATE KEY-----",
            ),
        ] {
            assert_eq!(show("some.setting", v, &known(&[])), want);
            assert_eq!(show("some.setting", want, &known(&[])), want, "stable");
        }
        for v in [
            "http://h:8081",
            "public.password_resets,public.orders",
            "a:b,c:d",
            "jdbc:mysql://h:3306/x?useSSL=true",
        ] {
            assert_eq!(show("some.setting", v, &known(&[])), v);
        }
    }

    #[test]
    fn traces() {
        let c = conf(&[
            ("database.password", "hunter2"),
            ("value.converter.basic.auth.user.info", "svc:regpass9"),
            (
                "producer.override.sasl.jaas.config",
                r#"X required username="u" password="jaaspw1";"#,
            ),
            ("connection.url", "jdbc:x://h/y?password=url%21pw"),
            ("odd", "zz"),
            ("db.pass", "ab"),
        ]);
        let l = literals(&c, &known(&["odd"]));
        assert!(!l.iter().any(|s| s.len() < 3), "{l:?}");
        let t = scrub(
            "FATAL: hunter2 rejected\n regpass9 jaaspw1 url!pw url%21pw\n\tat a.b.TokenReader.run(TokenReader.java:57)",
            &l,
        );
        assert_eq!(
            t,
            "FATAL: •••• rejected\n •••• •••• •••• ••••\n\tat a.b.TokenReader.run(TokenReader.java:57)"
        );
        // Nothing known about these: the patterns alone.
        for (t, gone) in [
            (
                "cannot open jdbc:mysql://h/x?user=a&password=tops3cret now",
                "tops3cret",
            ),
            ("url mongodb://root:tops3cret@h/db failed", "tops3cret"),
            (
                "sasl.jaas.config = P required password=\"tops3cret\";",
                "tops3cret",
            ),
            ("ssl.keystore.password: tops3cret", "tops3cret"),
            ("Authorization: Basic dG9wczNjcmV0", "dG9wczNjcmV0"),
        ] {
            let s = scrub(t, &[]);
            assert!(s.contains(MASK) && !s.contains(gone), "{s}");
        }
        assert!(scrub("jdbc:mysql://h/x?password=a now", &[]).ends_with(" now"));
        let plain = "Couldn't find or create file '/nonexistent/out.txt' for FileStreamSinkTask";
        assert_eq!(scrub(plain, &[]), plain);
    }

    #[test]
    fn saving_keeps_only_untouched_secrets() {
        let d = known(&["license"]);
        let stored = conf(&[
            ("connector.class", "A"),
            ("database.password", "hunter2"),
            ("license", "L1"),
            ("url", "x://u:pw123@h/a"),
            ("token.ref", "${env:T}"),
        ]);
        let shown = show_all(&stored, &d);
        assert!(!format!("{shown:?}").contains("hunter2"));
        assert_eq!(resolve(&shown, &stored, &d, &d).unwrap(), stored);

        let with = |k: &str, v: &str| {
            let mut c = shown.clone();
            c.insert(k.into(), v.into());
            resolve(&c, &stored, &d, &d)
        };
        assert_eq!(
            with("database.password", "new").unwrap()["database.password"],
            "new"
        );
        // A placeholder is never a value, whole or in part.
        assert!(with("database.password", "••••x").is_err());
        assert!(with("database.password", "x•••• ").is_err());
        assert!(with("new.password", MASK).is_err());
        // A hidden value never moves to another key, hidden or not.
        assert!(with("database.hostname", MASK).is_err());
        assert!(with("token.ref", MASK).is_err());
        assert!(with("url", MASK).is_err());
        // The password in a URL does not follow it to another host.
        assert!(with("url", "x://u:••••@evil/a").is_err());
        assert_eq!(with("url", "x://u:n@h2/a").unwrap()["url"], "x://u:n@h2/a");
        // A removed secret is gone.
        let mut c = shown.clone();
        c.remove("license");
        assert!(
            !resolve(&c, &stored, &d, &d)
                .unwrap()
                .contains_key("license")
        );
        // Another plugin that does not call it a password would show it from now on.
        let e = resolve(&shown, &stored, &d, &known(&[])).unwrap_err();
        assert!(e.contains("license") && !e.contains("L1"), "{e}");
        assert!(resolve(&conf(&[("database.password", MASK)]), &Conf::new(), &d, &d).is_err());
    }
}
