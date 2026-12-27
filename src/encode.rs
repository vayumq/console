// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! JSON typed by a person, encoded with a registered schema: the way back from decode.rs, and it
//! takes what decode.rs prints. Errors name the field: `amount.value: expected ...`.

use std::cell::Cell;

use apache_avro::schema::{
    DecimalSchema, FixedSchema, InnerDecimalSchema, NamesRef, RecordSchema, ResolvedSchema,
    UnionSchema,
};
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{Schema as Avro, types::Value as A};
use prost_reflect::prost::Message;
use prost_reflect::{
    Cardinality, DeserializeOptions, DynamicMessage, FileDescriptor, MessageDescriptor,
    ReflectMessage, Value as P,
};
use serde_json::Value;

use crate::decode::Parsed;

/// Nesting allowed in a value; a schema whose defaults contain themselves stops here.
const MAX_DEPTH: usize = 100;
/// Values tried for one message, counting every union branch.
const MAX_STEPS: usize = 2_000_000;

impl Parsed {
    /// The payload (the bytes after the header) for `text`. `message` is the Protobuf message's
    /// full name; without it, the only one in the schema.
    pub fn encode(&self, text: &str, message: Option<&str>) -> Result<Vec<u8>, String> {
        match self {
            Parsed::Avro(schema) => {
                let v = json(text)?;
                let names = ResolvedSchema::try_from(schema).map_err(|e| e.to_string())?;
                let enc = Enc {
                    names: names.get_names(),
                    steps: Cell::new(0),
                };
                let v = enc.avro(&v, schema, "", 0, false)?;
                GenericDatumWriter::builder(schema)
                    .build()
                    .and_then(|w| w.write_value_to_vec(v))
                    .map_err(|e| e.to_string())
            }
            Parsed::Json(s) => {
                let v = json(text)?;
                let schema = serde_json::from_str(&s.schema)
                    .map_err(|e| format!("the schema is not valid JSON: {e}"))?;
                let check = jsonschema::options()
                    .with_retriever(References(s.references.clone()))
                    .build(&schema)
                    .map_err(|e| format!("the schema cannot be used: {e}"))?;
                let errors: Vec<String> = check
                    .iter_errors(&v)
                    .take(5)
                    .map(|e| at(&pointer(e.instance_path().as_str()), &e.to_string()))
                    .collect();
                if errors.is_empty() {
                    Ok(text.trim().as_bytes().to_vec())
                } else {
                    Err(errors.join("; "))
                }
            }
            Parsed::Protobuf(file) => {
                let all = messages(file);
                let desc = match message {
                    Some(m) => all.iter().find(|d| d.full_name() == m).ok_or_else(|| {
                        format!("message {m} is not in the schema; it has: {}", names(&all))
                    })?,
                    None if all.len() == 1 => &all[0],
                    None => return Err(format!("choose a message: {}", names(&all))),
                };
                let v = json(text)?;
                let mut de = serde_json::Deserializer::from_str(text);
                let mut track = serde_path_to_error::Track::new();
                let msg = DynamicMessage::deserialize_with_options(
                    desc.clone(),
                    serde_path_to_error::Deserializer::new(&mut de, &mut track),
                    &DeserializeOptions::new(),
                )
                .map_err(|e| {
                    use serde_path_to_error::Segment;
                    let path = track.path();
                    let e = e.to_string();
                    // The field says where better than a line and column.
                    let e = e.split(" at line ").next().unwrap_or_default();
                    let got = path.iter().try_fold(&v, |v, s| match s {
                        Segment::Seq { index } => v.get(index),
                        Segment::Map { key } => v.get(key),
                        _ => None,
                    });
                    match got {
                        Some(x) if path.iter().len() > 0 => {
                            at(&path.to_string(), &format!("{e}, got {}", brief(x)))
                        }
                        _ => at(path.to_string().trim_matches('.'), e),
                    }
                })?;
                if let Some(f) = missing(&msg, "") {
                    return Err(at(&f, "missing, and the schema requires it"));
                }
                let mut out = index_of(desc);
                msg.encode(&mut out).map_err(|e| e.to_string())?;
                Ok(out)
            }
        }
    }

    /// Full names of the Protobuf messages, nested ones after their parent.
    pub fn message_names(&self) -> Vec<String> {
        match self {
            Parsed::Protobuf(file) => messages(file)
                .iter()
                .map(|d| d.full_name().to_string())
                .collect(),
            _ => vec![],
        }
    }
}

fn json(text: &str) -> Result<Value, String> {
    if text.trim().is_empty() {
        return Err("empty: write the JSON to encode".into());
    }
    serde_json::from_str(text).map_err(|e| format!("not valid JSON: {e}"))
}

fn at(path: &str, msg: &str) -> String {
    if path.is_empty() {
        msg.to_string()
    } else {
        format!("{path}: {msg}")
    }
}

// ---------------------------------------------------------------------------
// JSON Schema

/// `/items/2/sku` as `items[2].sku`, the way the other formats name a field.
fn pointer(p: &str) -> String {
    let mut out = String::new();
    for seg in p.split('/').skip(1) {
        let seg = seg.replace("~1", "/").replace("~0", "~");
        if !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit()) {
            out += &format!("[{seg}]");
        } else {
            out = join(&out, &seg);
        }
    }
    out
}

/// `$ref`s are answered from the references registered with the schema, never from the network.
struct References(std::collections::BTreeMap<String, String>);

impl jsonschema::Retrieve for References {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let uri = uri.as_str();
        let (_, text) = self
            .0
            .iter()
            .find(|(name, _)| uri == name.as_str() || uri.ends_with(&format!("/{name}")))
            .ok_or_else(|| format!("{uri} is not among the schema's references"))?;
        Ok(serde_json::from_str(text)?)
    }
}

// ---------------------------------------------------------------------------
// Protobuf

fn messages(file: &FileDescriptor) -> Vec<MessageDescriptor> {
    fn walk(d: MessageDescriptor, out: &mut Vec<MessageDescriptor>) {
        if d.is_map_entry() {
            return;
        }
        out.push(d.clone());
        d.child_messages().for_each(|c| walk(c, out));
    }
    let mut out = vec![];
    file.messages().for_each(|d| walk(d, &mut out));
    out
}

fn names(all: &[MessageDescriptor]) -> String {
    let n: Vec<&str> = all.iter().map(|d| d.full_name()).collect();
    n.join(", ")
}

/// The wire format's message indexes: a count and one index per level, zigzag varints; the first
/// message of the schema is the single byte 0.
fn index_of(desc: &MessageDescriptor) -> Vec<u8> {
    let mut path = vec![];
    let mut cur = desc.clone();
    loop {
        // `index()` counts among siblings, as decode.rs does.
        path.insert(0, message_index(&cur));
        match cur.parent_message() {
            Some(p) => cur = p,
            None => break,
        }
    }
    if path == [0] {
        return vec![0];
    }
    let mut out = vec![];
    for n in std::iter::once(path.len()).chain(path) {
        let mut n = (n as u64) << 1;
        while n >= 0x80 {
            out.push(n as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }
    out
}

fn message_index(d: &MessageDescriptor) -> usize {
    let same = |x: MessageDescriptor| x.full_name() == d.full_name();
    match d.parent_message() {
        Some(p) => p.child_messages().position(same),
        None => d.parent_file().messages().position(same),
    }
    .unwrap_or(0)
}

/// The first proto2 `required` field without a value: other readers refuse such a message.
fn missing(m: &DynamicMessage, path: &str) -> Option<String> {
    for f in m.descriptor().fields() {
        let here = join(path, f.name());
        if f.cardinality() == Cardinality::Required && !m.has_field(&f) {
            return Some(here);
        }
    }
    m.fields().find_map(|(f, v)| {
        let here = join(path, f.name());
        match v {
            P::Message(x) => missing(x, &here),
            P::List(l) => l.iter().enumerate().find_map(|(i, x)| {
                x.as_message()
                    .and_then(|x| missing(x, &format!("{here}[{i}]")))
            }),
            P::Map(e) => e
                .values()
                .find_map(|x| x.as_message().and_then(|x| missing(x, &here))),
            _ => None,
        }
    })
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_string()
    } else {
        format!("{path}.{name}")
    }
}

// ---------------------------------------------------------------------------
// Avro

struct Enc<'s> {
    names: &'s NamesRef<'s>,
    steps: Cell<usize>,
}

impl<'s> Enc<'s> {
    /// `default`: `v` is a field's default from the schema, where the first union branch that
    /// fits is meant (Avro specification, "Unions").
    fn avro(
        &self,
        v: &Value,
        schema: &'s Avro,
        path: &str,
        depth: usize,
        default: bool,
    ) -> Result<A, String> {
        self.steps.set(self.steps.get() + 1);
        if depth > MAX_DEPTH || self.steps.get() > MAX_STEPS {
            return Err(at(path, "nested too deeply to encode here"));
        }
        let bad = |want: &str| at(path, &format!("expected {want}, got {}", brief(v)));
        let int = |want: &str| {
            v.as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| bad(want))
        };
        let long = |want: &str| v.as_i64().ok_or_else(|| bad(want));
        const MS: &str = "a timestamp: whole milliseconds since 1970";
        const US: &str = "a timestamp: whole microseconds since 1970";
        const NS: &str = "a timestamp: whole nanoseconds since 1970";
        Ok(match schema {
            Avro::Ref { name } => {
                let s = self
                    .names
                    .get(name)
                    .ok_or_else(|| at(path, &format!("the schema does not define {name}")))?;
                return self.avro(v, s, path, depth + 1, default);
            }
            Avro::Null => v.is_null().then_some(A::Null).ok_or_else(|| bad("null"))?,
            Avro::Boolean => A::Boolean(v.as_bool().ok_or_else(|| bad("true or false"))?),
            Avro::Int => A::Int(int("a whole number (int, 32 bits)")?),
            Avro::Date => A::Date(int("a date: whole days since 1970-01-01")?),
            Avro::TimeMillis => A::TimeMillis(int("a time: whole milliseconds after midnight")?),
            Avro::Long => A::Long(long("a whole number (long, 64 bits)")?),
            Avro::TimeMicros => A::TimeMicros(long("a time: whole microseconds after midnight")?),
            Avro::TimestampMillis => A::TimestampMillis(long(MS)?),
            Avro::TimestampMicros => A::TimestampMicros(long(US)?),
            Avro::TimestampNanos => A::TimestampNanos(long(NS)?),
            Avro::LocalTimestampMillis => A::LocalTimestampMillis(long(MS)?),
            Avro::LocalTimestampMicros => A::LocalTimestampMicros(long(US)?),
            Avro::LocalTimestampNanos => A::LocalTimestampNanos(long(NS)?),
            Avro::Float => {
                let n = number(v).ok_or_else(|| bad("a number (float)"))?;
                if n.is_finite() && !(n as f32).is_finite() {
                    return Err(bad("a number that fits a 32-bit float"));
                }
                A::Float(n as f32)
            }
            Avro::Double => A::Double(number(v).ok_or_else(|| bad("a number (double)"))?),
            Avro::String => A::String(v.as_str().ok_or_else(|| bad("a string"))?.to_string()),
            Avro::Bytes => A::Bytes(latin1(v).ok_or_else(|| bad(BYTES))?),
            Avro::Fixed(FixedSchema { size, .. }) => {
                let b = latin1(v)
                    .filter(|b| b.len() == *size)
                    .ok_or_else(|| bad(&format!("{size} bytes, as {BYTES}")))?;
                A::Fixed(*size, b)
            }
            Avro::Duration(_) => {
                let b: [u8; 12] = latin1(v)
                    .and_then(|b| b.try_into().ok())
                    .ok_or_else(|| bad(&format!("a duration: 12 bytes, as {BYTES}")))?;
                A::Duration(b.into())
            }
            Avro::Uuid(_) => {
                let id = v.as_str().and_then(|s| s.parse().ok());
                A::Uuid(id.ok_or_else(|| {
                    bad("a UUID such as \"123e4567-e89b-12d3-a456-426614174000\"")
                })?)
            }
            Avro::BigDecimal => {
                let n = v.as_str().and_then(|s| s.parse().ok());
                A::BigDecimal(n.ok_or_else(|| bad("a number in quotes, such as \"12.50\""))?)
            }
            Avro::Decimal(d) if default => {
                // Defaults hold the raw bytes, not the number (Avro specification).
                let _ = d;
                A::Decimal(latin1(v).ok_or_else(|| bad(BYTES))?.into())
            }
            Avro::Decimal(d) => A::Decimal(decimal(v, d).map_err(|e| at(path, &e))?.into()),
            Avro::Enum(e) => {
                let i = e
                    .symbols
                    .iter()
                    .position(|s| Some(s.as_str()) == v.as_str());
                let i = i.ok_or_else(|| bad(&format!("one of {}", e.symbols.join(", "))))?;
                A::Enum(i as u32, e.symbols[i].clone())
            }
            Avro::Array(s) => {
                let items = v.as_array().ok_or_else(|| bad("a list [...]"))?;
                let items = items.iter().enumerate().map(|(i, x)| {
                    self.avro(x, &s.items, &format!("{path}[{i}]"), depth + 1, default)
                });
                A::Array(items.collect::<Result<_, _>>()?)
            }
            Avro::Map(s) => {
                let o = v.as_object().ok_or_else(|| bad("an object {...}"))?;
                let o = o.iter().map(|(k, x)| {
                    self.avro(x, &s.types, &join(path, k), depth + 1, default)
                        .map(|x| (k.clone(), x))
                });
                A::Map(o.collect::<Result<_, _>>()?)
            }
            Avro::Record(r) => self.record(v, r, path, depth, default)?,
            Avro::Union(u) => self.union(v, u, path, depth, default)?,
        })
    }

    fn record(
        &self,
        v: &Value,
        r: &'s RecordSchema,
        path: &str,
        depth: usize,
        default: bool,
    ) -> Result<A, String> {
        let o = v.as_object().ok_or_else(|| {
            let want = format!("an object {{...}} for {}", r.name);
            at(path, &format!("expected {want}, got {}", brief(v)))
        })?;
        if let Some(k) = o.keys().find(|k| r.fields.iter().all(|f| f.name != **k)) {
            let known: Vec<&str> = r.fields.iter().map(|f| f.name.as_str()).collect();
            let msg = format!("{} has no such field; it has {}", r.name, known.join(", "));
            return Err(at(&join(path, k), &msg));
        }
        let fields = r.fields.iter().map(|f| {
            let here = join(path, &f.name);
            let v = match (o.get(&f.name), &f.default) {
                (Some(v), _) => self.avro(v, &f.schema, &here, depth + 1, default)?,
                (None, Some(d)) => self.avro(d, &f.schema, &here, depth + 1, true)?,
                (None, None) => {
                    let null = matches!(&f.schema, Avro::Union(u) if u.is_nullable());
                    let msg = "missing, and the schema gives no default";
                    let hint = if null {
                        "; write null for no value"
                    } else {
                        ""
                    };
                    return Err(at(&here, &format!("{msg}{hint}")));
                }
            };
            Ok((f.name.clone(), v))
        });
        Ok(A::Record(fields.collect::<Result<_, String>>()?))
    }

    /// Takes the plain value, as decode.rs prints it, or Avro's own JSON form that names the
    /// branch: `{"string": "x"}`. A value that fits several branches must name one.
    fn union(
        &self,
        v: &Value,
        u: &'s UnionSchema,
        path: &str,
        depth: usize,
        default: bool,
    ) -> Result<A, String> {
        let mut fits: Vec<(u32, A)> = vec![];
        let mut why = vec![];
        for (i, s) in u.variants().iter().enumerate() {
            match self.avro(v, s, path, depth + 1, default) {
                Ok(x) => {
                    fits.push((i as u32, x));
                    // Any number type that fits holds the same number.
                    if default || v.is_number() || v.is_null() {
                        break;
                    }
                }
                Err(e) if !matches!(s, Avro::Null) => why.push(e),
                Err(_) => {}
            }
        }
        let names: Vec<String> = u.variants().iter().map(|s| self.branch(s)).collect();
        if fits.len() != 1
            && let Some(o) = v.as_object().filter(|o| o.len() == 1)
            && let Some((k, x)) = o.iter().next()
            && let Some(i) = names.iter().position(|n| n == k)
        {
            let x = self.avro(x, &u.variants()[i], path, depth + 1, default)?;
            return Ok(A::Union(i as u32, Box::new(x)));
        }
        match fits.len() {
            1 => {
                let (i, x) = fits.remove(0);
                Ok(A::Union(i, Box::new(x)))
            }
            0 if why.len() == 1 => Err(why.remove(0)),
            0 => {
                let msg = format!("expected one of {}, got {}", names.join(", "), brief(v));
                Err(at(path, &msg))
            }
            _ => {
                let f: Vec<&str> = fits
                    .iter()
                    .map(|(i, _)| names[*i as usize].as_str())
                    .collect();
                let msg = format!(
                    "fits {}; name the one you mean, as {{\"{}\": ...}}",
                    f.join(" and "),
                    f[0]
                );
                Err(at(path, &msg))
            }
        }
    }

    /// A union branch's name in Avro's JSON form.
    fn branch(&self, s: &Avro) -> String {
        match s {
            Avro::Ref { name } => name.to_string(),
            Avro::Record(r) => r.name.to_string(),
            Avro::Enum(e) => e.name.to_string(),
            Avro::Fixed(f) | Avro::Duration(f) => f.name.to_string(),
            Avro::Decimal(DecimalSchema {
                inner: InnerDecimalSchema::Fixed(f),
                ..
            }) => f.name.to_string(),
            Avro::Uuid(apache_avro::schema::UuidSchema::Fixed(f)) => f.name.to_string(),
            Avro::Uuid(apache_avro::schema::UuidSchema::String) => "string".into(),
            Avro::Null => "null".into(),
            Avro::Boolean => "boolean".into(),
            Avro::Int | Avro::Date | Avro::TimeMillis => "int".into(),
            Avro::Float => "float".into(),
            Avro::Double => "double".into(),
            Avro::String => "string".into(),
            Avro::Array(_) => "array".into(),
            Avro::Map(_) => "map".into(),
            Avro::Union(_) => "union".into(),
            Avro::Bytes | Avro::Decimal(_) | Avro::BigDecimal | Avro::Uuid(_) => "bytes".into(),
            _ => "long".into(),
        }
    }
}

const BYTES: &str = "text with one character per byte (\\u0000 to \\u00ff)";

/// Bytes as decode.rs prints them: ISO-8859-1 text.
fn latin1(v: &Value) -> Option<Vec<u8>> {
    v.as_str()?
        .chars()
        .map(|c| u8::try_from(u32::from(c)).ok())
        .collect()
}

fn number(v: &Value) -> Option<f64> {
    match v.as_str() {
        Some("NaN") => Some(f64::NAN),
        Some("Infinity") => Some(f64::INFINITY),
        Some("-Infinity") => Some(f64::NEG_INFINITY),
        _ => v.as_f64(),
    }
}

/// The decimal number in `v` as Avro stores it: the digits without the point, big-endian two's
/// complement. Quoted, because a JSON number may already have lost digits.
fn decimal(v: &Value, d: &DecimalSchema) -> Result<Vec<u8>, String> {
    let want = format!(
        "expected a number in quotes with at most {} digits, {} of them after the point",
        d.precision, d.scale
    );
    let bad = || format!("{want}, got {}", brief(v));
    let text = match v {
        Value::String(s) => s.clone(),
        Value::Number(n) if n.is_i64() => n.to_string(),
        _ => return Err(bad()),
    };
    let (neg, digits) = match text.strip_prefix('-') {
        Some(t) => (true, t),
        None => (false, text.as_str()),
    };
    let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let ok = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() || !ok(whole) || !ok(frac) || frac.len() > d.scale {
        return Err(bad());
    }
    let all = format!("{whole}{frac:0<width$}", width = d.scale);
    if all.trim_start_matches('0').len() > d.precision {
        return Err(bad());
    }
    // ponytail: i128 holds 38 digits, as much as the databases that feed Avro decimals allow.
    let n: i128 = all
        .parse()
        .map_err(|_| "decimals with more than 38 digits can't be written here".to_string())?;
    let mut bytes = (if neg { -n } else { n }).to_be_bytes().to_vec();
    while bytes.len() > 1
        && (bytes[0] == 0 && bytes[1] < 0x80 || bytes[0] == 0xff && bytes[1] >= 0x80)
    {
        bytes.remove(0);
    }
    match &d.inner {
        InnerDecimalSchema::Fixed(f) if bytes.len() > f.size => Err(bad()),
        _ => Ok(bytes),
    }
}

/// The value as the person typed it, short enough for an error line.
fn brief(v: &Value) -> String {
    let s = v.to_string();
    if s.chars().count() > 40 {
        format!("{}...", s.chars().take(40).collect::<String>())
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::Source;
    use serde_json::json;

    fn parse(kind: &str, schema: &str, refs: &[(&str, &str)]) -> Parsed {
        Parsed::parse(&Source {
            kind: kind.into(),
            schema: schema.into(),
            references: refs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        })
        .unwrap()
    }

    /// Encoded and decoded, and once more from the printed text with the same outcome.
    fn round(p: &Parsed, v: &Value, m: Option<&str>) -> Value {
        let go = |v: &Value| p.decode(&p.encode(&v.to_string(), m).unwrap()).unwrap();
        let back = go(v);
        assert_eq!(go(&back), back);
        back
    }

    fn err(p: &Parsed, v: Value) -> String {
        p.encode(&v.to_string(), None).unwrap_err()
    }

    const MONEY: &str = r#"{"type":"record","name":"Money","namespace":"shop","fields":[
        {"name":"value","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
        {"name":"currency","type":{"type":"enum","name":"Cur","symbols":["INR","USD"]},"default":"INR"}]}"#;
    const ORDER: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[
        {"name":"id","type":"string"},
        {"name":"amount","type":"shop.Money"},
        {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"},"default":0},
        {"name":"day","type":["null",{"type":"int","logicalType":"date"}],"default":null},
        {"name":"ref","type":["null",{"type":"string","logicalType":"uuid"}],"default":null},
        {"name":"lines","type":{"type":"array","items":{"type":"record","name":"Line","fields":[
            {"name":"sku","type":"string"},{"name":"qty","type":"int"}]}},"default":[]},
        {"name":"tags","type":{"type":"map","values":["null","string","long"]},"default":{}},
        {"name":"raw","type":["null","bytes"],"default":null},
        {"name":"total","type":["null",{"type":"fixed","name":"D","size":4,"logicalType":"decimal","precision":8,"scale":3}],"default":null},
        {"name":"next","type":["null","Order"],"default":null}]}"#;

    fn order() -> Parsed {
        parse("AVRO", ORDER, &[("shop.Money", MONEY)])
    }

    #[test]
    fn avro_round_trip() {
        let p = order();
        // Defaults fill in what is left out.
        let small = round(&p, &json!({"id": "a", "amount": {"value": "499.5"}}), None);
        assert_eq!(
            small["amount"],
            json!({"value": "499.50", "currency": "INR"})
        );
        assert_eq!(
            (&small["at"], &small["day"], &small["lines"]),
            (&json!(0), &json!(null), &json!([]))
        );
        let full = json!({
            "id": "ord ₹", "amount": {"value": "-0.05", "currency": "USD"}, "at": 9007199254740993i64,
            "day": 20000, "ref": "123e4567-e89b-12d3-a456-426614174000",
            "lines": [{"sku": "s1", "qty": 2}, {"sku": "s2", "qty": -1}],
            "tags": {"a": null, "b": "x", "c": 7}, "raw": "\u{0}\u{ff}", "total": "-12345.678",
            "next": {"id": "b", "amount": {"value": "99999999.99", "currency": "INR"}, "at": 1, "day": null,
                     "ref": null, "lines": [], "tags": {}, "raw": null, "total": "0.000", "next": null}});
        assert_eq!(round(&p, &full, None), full);
        // Avro's own JSON form, with the union branch named.
        let tagged = json!({"id": "a", "amount": {"value": "1.00"}, "day": {"int": 3}, "tags": {"k": {"string": "x"}}});
        let v = round(&p, &tagged, None);
        assert_eq!((&v["day"], &v["tags"]["k"]), (&json!(3), &json!("x")));
    }

    #[test]
    fn avro_errors_name_the_field() {
        let p = order();
        let with = |k: &str, v: Value| {
            let mut o = json!({"id": "a", "amount": {"value": "1.00"}});
            o[k] = v;
            err(&p, o)
        };
        assert_eq!(
            with("amount", json!({"value": "1.005"})),
            "amount.value: expected a number in quotes with at most 10 digits, 2 of them after the point, got \"1.005\""
        );
        assert!(
            with("amount", json!({"value": 1.5}))
                .starts_with("amount.value: expected a number in quotes")
        );
        assert!(with("amount", json!({"value": "123456789.00"})).starts_with("amount.value: "));
        assert!(
            with("amount", json!({"value": "1", "currency": "EUR"}))
                .contains("amount.currency: expected one of INR, USD, got \"EUR\"")
        );
        assert!(
            with(
                "lines",
                json!([{"sku": "s", "qty": 1}, {"sku": "s", "qty": "2"}])
            )
            .starts_with("lines[1].qty: expected a whole number (int, 32 bits), got \"2\"")
        );
        assert!(
            with("lines", json!([{"sku": "s", "qty": 3000000000i64}]))
                .starts_with("lines[0].qty: ")
        );
        assert!(with("lines", json!([{"sku": "s"}])).starts_with("lines[0].qty: missing"));
        assert!(
            with("tags", json!({"k": true}))
                .starts_with("tags.k: expected one of null, string, long, got true")
        );
        assert!(with("day", json!("2026-12-25")).starts_with("day: expected a date"));
        assert!(with("ref", json!("nope")).starts_with("ref: expected a UUID"));
        assert!(
            with("raw", json!("₹")).starts_with("raw: expected text with one character per byte")
        );
        assert!(
            with("nmae", json!(1))
                .starts_with("nmae: shop.Order has no such field; it has id, amount")
        );
        assert!(with("next", json!({"id": "b"})).starts_with("next.amount: missing"));
        assert!(err(&p, json!([1])).starts_with("expected an object"));
        assert!(
            p.encode("{nope", None)
                .unwrap_err()
                .starts_with("not valid JSON")
        );
        assert!(p.encode(" ", None).unwrap_err().starts_with("empty"));
    }

    #[test]
    fn avro_unions_do_not_guess() {
        let p = parse(
            "AVRO",
            r#"["null", "string", "bytes",
            {"type":"record","name":"A","fields":[{"name":"x","type":"int"}]},
            {"type":"record","name":"B","fields":[{"name":"x","type":"long"}]}]"#,
            &[],
        );
        assert!(err(&p, json!("a")).starts_with("fits string and bytes; name the one you mean"));
        assert!(err(&p, json!({"x": 1})).contains("fits A and B"));
        assert_eq!(p.encode(r#"{"bytes":"a"}"#, None).unwrap(), [4, 2, b'a']);
        assert_eq!(p.encode(r#"{"B":{"x":1}}"#, None).unwrap(), [8, 2]);
        assert_eq!(p.encode("null", None).unwrap(), [0]);
        // The branch is named, so its own error is the useful one.
        assert!(err(&p, json!({"B": {"x": "1"}})).starts_with("x: expected a whole number"));
    }

    #[test]
    fn avro_floats_and_endless_defaults() {
        let p = parse("AVRO", r#"["null","double"]"#, &[]);
        assert_eq!(round(&p, &json!("NaN"), None), json!("NaN"));
        assert_eq!(round(&p, &json!(1.5), None), json!(1.5));
        let p = parse("AVRO", r#""float""#, &[]);
        assert!(err(&p, json!(1e300)).contains("32-bit"));
        // A type whose default contains itself must not overflow the stack.
        let schema =
            r#"{"type":"record","name":"R","fields":[{"name":"r","type":"R","default":{}}]}"#;
        if let Ok(p) = Parsed::parse(&Source {
            kind: "AVRO".into(),
            schema: schema.into(),
            references: Default::default(),
        }) {
            assert!(
                p.encode("{}", None)
                    .unwrap_err()
                    .contains("nested too deeply")
            );
        }
    }

    #[test]
    fn json_schema() {
        let p = parse(
            "JSON",
            r##"{"type":"object","required":["id","who"],"properties":{"id":{"type":"string"},
                "who":{"$ref":"who.json"},"lines":{"type":"array","items":{"type":"object","properties":{"qty":{"type":"integer"}}}}}}"##,
            &[(
                "who.json",
                r#"{"type":"object","properties":{"age":{"type":"integer","minimum":0}}}"#,
            )],
        );
        let text = r#"{"id": "a", "who": {"age": 3}, "big": 12345678901234567890123}"#;
        // Sent as typed: nothing is reformatted, no digits are lost.
        assert_eq!(p.encode(text, None).unwrap(), text.as_bytes());
        assert!(err(&p, json!({"id": 1, "who": {}})).starts_with("id: "));
        assert!(err(&p, json!({"id": "a", "who": {"age": -1}})).starts_with("who.age: "));
        assert!(
            err(
                &p,
                json!({"id": "a", "who": {}, "lines": [{}, {"qty": "x"}]})
            )
            .starts_with("lines[1].qty: ")
        );
        assert!(err(&p, json!({"id": "a"})).contains("who"));
        let p = parse("JSON", r#"{"$ref":"http://127.0.0.1:1/x.json"}"#, &[]);
        assert!(err(&p, json!(1)).contains("not among the schema's references"));
    }

    const PROTO: &str = "syntax = \"proto3\"; package shop; import \"money.proto\"; import \"google/protobuf/timestamp.proto\";
        message First { string x = 1; }
        message Order { string id = 1; Money amount = 2; map<string, int32> counts = 3;
            message Line { string sku = 1; int32 qty = 2; message Deep { bool ok = 1; } }
            repeated Line lines = 4; google.protobuf.Timestamp at = 5;
            enum State { NEW = 0; PAID = 1; } State state = 6; optional string note = 7;
            oneof pay { string upi = 8; string card = 9; } bytes raw = 10; int64 big = 11; }";

    #[test]
    fn protobuf_round_trip() {
        let money = "syntax = \"proto3\"; package shop; message Money { int64 value = 1; string currency = 2; }";
        let p = parse("PROTOBUF", PROTO, &[("money.proto", money)]);
        assert_eq!(
            p.message_names(),
            [
                "shop.First",
                "shop.Order",
                "shop.Order.Line",
                "shop.Order.Line.Deep"
            ]
        );
        let v = json!({"id": "o", "amount": {"value": "9007199254740993", "currency": "INR"}, "counts": {"a": 1},
                       "lines": [{"sku": "s", "qty": 2}], "at": "2026-12-25T10:00:00Z", "state": "PAID", "note": "n",
                       "upi": "a@b", "raw": "AP8=", "big": "5"});
        assert_eq!(round(&p, &v, Some("shop.Order")), v);
        // Message indexes: the first message is one zero byte, others are counted out.
        assert_eq!(p.encode("{}", Some("shop.First")).unwrap(), [0]);
        assert_eq!(p.encode("{}", Some("shop.Order")).unwrap(), [2, 2]);
        // The map's own entry type sits before Line, as in every compiled descriptor.
        let line = p.encode(r#"{"sku":"s"}"#, Some("shop.Order.Line")).unwrap();
        assert_eq!(p.decode(&line).unwrap(), json!({"sku": "s", "qty": 0}));
        let deep = p
            .encode(r#"{"ok":true}"#, Some("shop.Order.Line.Deep"))
            .unwrap();
        assert_eq!(p.decode(&deep).unwrap(), json!({"ok": true}));

        let bad = |v: Value| p.encode(&v.to_string(), Some("shop.Order")).unwrap_err();
        assert!(
            bad(json!({"amount": {"value": "x"}})).starts_with("amount.value: "),
            "{}",
            bad(json!({"amount": {"value": "x"}}))
        );
        assert!(bad(json!({"lines": [{}, {"qty": "x"}]})).starts_with("lines[1].qty: "));
        assert!(bad(json!({"nope": 1})).contains("nope"));
        assert!(bad(json!({"state": "GONE"})).starts_with("state: "));
        assert_eq!(
            bad(json!({"upi": "a", "card": "b"})),
            "multiple fields provided for oneof 'pay'"
        );
        assert!(
            p.encode("{}", None)
                .unwrap_err()
                .starts_with("choose a message: shop.First")
        );
        assert!(
            p.encode("{}", Some("shop.Nope"))
                .unwrap_err()
                .contains("is not in the schema")
        );
    }

    #[test]
    fn protobuf_required_fields() {
        let p = parse(
            "PROTOBUF",
            "syntax = \"proto2\"; message A { required string id = 1; repeated B b = 2; } message B { required int32 n = 1; }",
            &[],
        );
        let bad = |t: &str| p.encode(t, Some("A")).unwrap_err();
        assert!(bad("{}").starts_with("id: missing"));
        assert!(bad(r#"{"id":"x","b":[{"n":1},{}]}"#).starts_with("b[1].n: missing"));
        assert!(p.encode(r#"{"id":"x","b":[{"n":1}]}"#, Some("A")).is_ok());
    }
}
