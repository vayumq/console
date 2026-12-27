// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Records in the Schema Registry wire format (magic byte 0, big-endian schema id, for Protobuf
//! the message indexes, then the payload) decoded to JSON, as the VayuMQ broker's registry does
//! (src/registry/wire.rs). Avro: plain values, bytes and fixed as ISO-8859-1 strings, decimals as
//! the number in quotes. JSON Schema: the payload as is. Protobuf: the proto3 JSON mapping.
//!
//! No console-specific dependencies: this file moves to a shared crate (vayumq-schema) as is.
//! Fetching schemas is the caller's job: it hands over the schema text and its references.

use std::collections::BTreeMap;

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::{NamesRef, ResolvedSchema};
use apache_avro::{Schema as Avro, types::Value as A};
use prost_reflect::{DynamicMessage, FileDescriptor, MessageDescriptor, SerializeOptions};
use protox::Compiler;
use protox::file::{File, FileResolver, GoogleFileResolver};
use serde_json::{Map, Value, json};

/// A registered schema: its type (AVRO, JSON or PROTOBUF, as in the registry's `schemaType`),
/// its text, and the text of every schema it references, directly or not, by reference name.
#[derive(Clone)]
pub struct Source {
    pub kind: String,
    pub schema: String,
    pub references: BTreeMap<String, String>,
}

/// A schema parsed once, to decode many records.
pub enum Parsed {
    Avro(Avro),
    /// Payloads are JSON already; the schema is only needed to check one (src/encode.rs).
    Json(Source),
    Protobuf(FileDescriptor),
}

/// The schema id of a wire-format record, and the bytes after it.
pub fn header(bytes: &[u8]) -> Option<(i32, &[u8])> {
    match bytes {
        [0, a, b, c, d, rest @ ..] => Some((i32::from_be_bytes([*a, *b, *c, *d]), rest)),
        _ => None,
    }
}

impl Parsed {
    pub fn parse(s: &Source) -> Result<Parsed, String> {
        match s.kind.as_str() {
            "" | "AVRO" => {
                let schema = if s.references.is_empty() {
                    Avro::parse_str(&s.schema).map_err(|e| e.to_string())?
                } else {
                    let (mut schema, defs) =
                        Avro::parse_str_with_list(&s.schema, s.references.values())
                            .map_err(|e| e.to_string())?;
                    schema.denormalize(&defs).map_err(|e| e.to_string())?;
                    schema
                };
                Ok(Parsed::Avro(schema))
            }
            "JSON" => Ok(Parsed::Json(s.clone())),
            "PROTOBUF" => protobuf(s).map(Parsed::Protobuf),
            k => Err(format!("unknown schema type {k}")),
        }
    }

    /// The JSON for a payload (the bytes after the header).
    pub fn decode(&self, mut payload: &[u8]) -> Result<Value, String> {
        match self {
            Parsed::Avro(schema) => {
                let reader = GenericDatumReader::builder(schema)
                    .build()
                    .map_err(|e| e.to_string())?;
                let v = reader.read_value(&mut payload).map_err(|e| e.to_string())?;
                if !payload.is_empty() {
                    return Err("trailing bytes after the Avro value".into());
                }
                let names = ResolvedSchema::try_from(schema).map_err(|e| e.to_string())?;
                Ok(from_avro(v, schema, names.get_names()))
            }
            Parsed::Json(_) => serde_json::from_slice(payload).map_err(|e| e.to_string()),
            Parsed::Protobuf(file) => {
                let desc = message(file, &mut payload)?;
                let msg = DynamicMessage::decode(desc, payload).map_err(|e| e.to_string())?;
                let opts = SerializeOptions::new().skip_default_fields(false);
                msg.serialize_with_options(serde_json::value::Serializer, &opts)
                    .map_err(|e| e.to_string())
            }
        }
    }
}

/// Reads the message indexes off `payload` and finds the message they mean.
pub fn message(file: &FileDescriptor, payload: &mut &[u8]) -> Result<MessageDescriptor, String> {
    let mut desc: Option<MessageDescriptor> = None;
    for i in indexes(payload)? {
        let n = usize::try_from(i).map_err(|_| "negative message index")?;
        let next = match &desc {
            None => file.messages().nth(n),
            Some(d) => d.child_messages().nth(n),
        };
        desc = Some(next.ok_or_else(|| format!("message index {i} is not in the schema"))?);
    }
    desc.ok_or_else(|| "no message index".into())
}

/// .proto source and its imports, compiled in memory (never read from disk).
struct Sources(BTreeMap<String, String>);

impl FileResolver for Sources {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        match self.0.get(name) {
            Some(src) => File::from_source(name, src),
            None => GoogleFileResolver::new().open_file(name),
        }
    }
}

fn protobuf(s: &Source) -> Result<FileDescriptor, String> {
    let mut root = "schema.proto".to_string();
    while s.references.contains_key(&root) {
        root.insert(0, '_');
    }
    let mut files = s.references.clone();
    files.insert(root.clone(), s.schema.clone());
    let mut c = Compiler::with_file_resolver(Sources(files));
    c.open_file(&root).map_err(|e| e.to_string())?;
    c.descriptor_pool()
        .get_file_by_name(&root)
        .ok_or_else(|| "the Protobuf schema did not compile".into())
}

/// Message indexes: a zigzag varint count, then that many zigzag varints; a count of 0 means [0].
fn indexes(buf: &mut &[u8]) -> Result<Vec<i64>, String> {
    let mut varint = || -> Result<i64, String> {
        let mut n: u64 = 0;
        for shift in (0..64).step_by(7) {
            let (&b, rest) = buf.split_first().ok_or("truncated message indexes")?;
            *buf = rest;
            n |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
            }
        }
        Err("bad varint in message indexes".into())
    };
    let count = varint()?;
    if count == 0 {
        return Ok(vec![0]);
    }
    if !(1..=100).contains(&count) {
        return Err(format!("bad message index count {count}"));
    }
    (0..count).map(|_| varint()).collect()
}

fn bytes(b: &[u8]) -> Value {
    Value::String(b.iter().map(|&c| char::from(c)).collect())
}

/// JSON has no NaN or infinity: named as in Protobuf's JSON mapping, not turned into null.
fn float(f: f64) -> Value {
    if f.is_finite() {
        json!(f)
    } else if f.is_nan() {
        json!("NaN")
    } else {
        json!(if f > 0.0 { "Infinity" } else { "-Infinity" })
    }
}

/// An Avro decimal (big-endian two's complement, without the point) as the number it means.
fn decimal(b: &[u8], scale: usize) -> Option<String> {
    let neg = b.first().is_some_and(|x| *x >= 0x80);
    let fill = if neg { 0xff } else { 0 };
    let cut = b.len().saturating_sub(16);
    if b[..cut].iter().any(|x| *x != fill) || (cut > 0 && (b[cut] >= 0x80) != neg) {
        return None;
    }
    let mut full = [fill; 16];
    full[16 - (b.len() - cut)..].copy_from_slice(&b[cut..]);
    let digits = format!(
        "{:0>width$}",
        i128::from_be_bytes(full).unsigned_abs(),
        width = scale + 1
    );
    let (whole, frac) = digits.split_at(digits.len() - scale);
    let point = if scale > 0 { "." } else { "" };
    Some(format!(
        "{}{whole}{point}{frac}",
        if neg { "-" } else { "" }
    ))
}

/// `schema` and `names` say which union branch, and how many digits a decimal has.
fn from_avro(v: A, schema: &Avro, names: &NamesRef<'_>) -> Value {
    if let Avro::Ref { name } = schema {
        return names
            .get(name)
            .map_or(Value::Null, |s| from_avro(v, s, names));
    }
    match (v, schema) {
        (A::Union(i, b), Avro::Union(u)) => u
            .variants()
            .get(i as usize)
            .map_or(Value::Null, |s| from_avro(*b, s, names)),
        (A::Array(a), Avro::Array(s)) => a
            .into_iter()
            .map(|x| from_avro(x, &s.items, names))
            .collect(),
        (A::Map(m), Avro::Map(s)) => Value::Object(
            m.into_iter()
                .map(|(k, v)| (k, from_avro(v, &s.types, names)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        (A::Record(fs), Avro::Record(s)) => Value::Object(
            fs.into_iter()
                .zip(&s.fields)
                .map(|((k, v), f)| (k, from_avro(v, &f.schema, names)))
                .collect::<Map<_, _>>(),
        ),
        (A::Decimal(d), Avro::Decimal(s)) => {
            Vec::<u8>::try_from(d).map_or(Value::Null, |b| match decimal(&b, s.scale) {
                Some(n) => Value::String(n),
                None => bytes(&b),
            })
        }
        (v, _) => leaf(v),
    }
}

fn leaf(v: A) -> Value {
    match v {
        A::Boolean(b) => json!(b),
        A::Int(n) | A::Date(n) | A::TimeMillis(n) => json!(n),
        A::Long(n)
        | A::TimeMicros(n)
        | A::TimestampMillis(n)
        | A::TimestampMicros(n)
        | A::TimestampNanos(n)
        | A::LocalTimestampMillis(n)
        | A::LocalTimestampMicros(n)
        | A::LocalTimestampNanos(n) => json!(n),
        A::Float(f) => float(f64::from(f)),
        A::Double(f) => float(f),
        A::Bytes(b) | A::Fixed(_, b) => bytes(&b),
        A::String(s) | A::Enum(_, s) => Value::String(s),
        A::BigDecimal(d) => Value::String(d.to_string()),
        A::Duration(d) => bytes(&<[u8; 12]>::from(d)),
        A::Uuid(u) => Value::String(u.to_string()),
        // Null, and nothing else: from_avro() took the nested values.
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::writer::datum::GenericDatumWriter;
    use prost_reflect::prost::Message;

    fn src(kind: &str, schema: &str, refs: &[(&str, &str)]) -> Source {
        Source {
            kind: kind.into(),
            schema: schema.into(),
            references: refs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn header_and_indexes() {
        assert_eq!(header(&[0, 0, 0, 0, 5, 1]), Some((5, &[1u8][..])));
        assert_eq!(header(&[1, 0, 0, 0, 5]), None);
        assert_eq!(header(&[0, 0, 0]), None);
        let mut b: &[u8] = &[4, 2, 0, 7];
        assert_eq!(indexes(&mut b).unwrap(), vec![1, 0]);
        assert_eq!(b, &[7]);
        assert!(indexes(&mut &[2u8][..]).is_err());
    }

    #[test]
    fn avro_with_a_reference() {
        let money = r#"{"type":"record","name":"Money","namespace":"shop","fields":[{"name":"value","type":"long"},{"name":"currency","type":"string"}]}"#;
        let order = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"},{"name":"amount","type":"shop.Money"},{"name":"note","type":["null","string"],"default":null}]}"#;
        let p = Parsed::parse(&src("AVRO", order, &[("shop.Money", money)])).unwrap();
        let Parsed::Avro(schema) = &p else { panic!() };
        let v = A::Record(vec![
            ("id".into(), A::String("ord_1".into())),
            (
                "amount".into(),
                A::Record(vec![
                    ("value".into(), A::Long(49900)),
                    ("currency".into(), A::String("INR".into())),
                ]),
            ),
            (
                "note".into(),
                A::Union(1, Box::new(A::String("gift".into()))),
            ),
        ]);
        let bytes = GenericDatumWriter::builder(schema)
            .build()
            .unwrap()
            .write_value_to_vec(v)
            .unwrap();
        assert_eq!(
            p.decode(&bytes).unwrap(),
            json!({"id": "ord_1", "amount": {"value": 49900, "currency": "INR"}, "note": "gift"})
        );
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(p.decode(&extra).is_err());
    }

    #[test]
    fn protobuf_nested_message_and_import() {
        let money = "syntax = \"proto3\"; package shop; message Money { int64 value = 1; string currency = 2; }";
        let order = "syntax = \"proto3\"; package shop; import \"money.proto\";
            message Other { string x = 1; }
            message Order { string id = 1; Money amount = 2; message Line { string sku = 1; int32 qty = 2; } }";
        let p = Parsed::parse(&src("PROTOBUF", order, &[("money.proto", money)])).unwrap();
        let Parsed::Protobuf(file) = &p else { panic!() };
        let order_desc = file.messages().nth(1).unwrap();
        let line = order_desc.child_messages().next().unwrap();
        let mut m = DynamicMessage::new(line);
        m.set_field_by_name("sku", prost_reflect::Value::String("sku_7".into()));
        m.set_field_by_name("qty", prost_reflect::Value::I32(3));
        // Indexes [1, 0]: the first message nested in the second top-level one.
        let mut payload = vec![4, 2, 0];
        payload.extend(m.encode_to_vec());
        assert_eq!(
            p.decode(&payload).unwrap(),
            json!({"sku": "sku_7", "qty": 3})
        );
        let mut o = DynamicMessage::new(order_desc.clone());
        o.set_field_by_name("id", prost_reflect::Value::String("ord_1".into()));
        let mut payload = vec![2, 2]; // [1]
        payload.extend(o.encode_to_vec());
        assert_eq!(p.decode(&payload).unwrap()["id"], "ord_1");
        assert!(p.decode(&[2, 20]).is_err()); // index 10 does not exist
    }

    #[test]
    fn json_and_errors() {
        let p = Parsed::parse(&src("JSON", r#"{"type":"object"}"#, &[])).unwrap();
        assert_eq!(p.decode(br#"{"a":1}"#).unwrap(), json!({"a": 1}));
        assert!(p.decode(b"{nope").is_err());
        assert!(Parsed::parse(&src("AVRO", "{bad", &[])).is_err());
        assert!(Parsed::parse(&src("PROTOBUF", "message {", &[])).is_err());
        assert!(Parsed::parse(&src("XML", "", &[])).is_err());
    }
}
