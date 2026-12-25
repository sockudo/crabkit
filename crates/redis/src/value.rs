//! Protocol-independent reply values (RESP2 and RESP3).

use redis::Value as Redis;

/// A Redis reply, whichever protocol version produced it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Nil,
    Int(i64),
    Double(f64),
    Bool(bool),
    /// simple, bulk and verbatim strings, big numbers
    Bytes(Vec<u8>),
    /// arrays and sets
    Array(Vec<Value>),
    /// RESP3 maps (RESP2 servers return flat arrays instead)
    Map(Vec<(Value, Value)>),
    Error(String),
}

impl Value {
    pub fn into_bytes(self) -> Option<Vec<u8>> {
        match self {
            Value::Bytes(b) => Some(b),
            Value::Int(i) => Some(i.to_string().into_bytes()),
            _ => None,
        }
    }

    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            Value::Bytes(b) => std::str::from_utf8(b).ok()?.parse().ok(),
            _ => None,
        }
    }

    /// Key/value pairs from a RESP3 map or a flat RESP2 array.
    pub fn into_pairs(self) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        match self {
            Value::Map(m) => {
                Some(m.into_iter().filter_map(|(k, v)| Some((k.into_bytes()?, v.into_bytes()?))).collect())
            }
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len() / 2);
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    out.push((k.into_bytes()?, v.into_bytes()?));
                }
                Some(out)
            }
            _ => None,
        }
    }
}

impl From<Redis> for Value {
    fn from(value: Redis) -> Self {
        match value {
            Redis::Nil => Self::Nil,
            Redis::Int(i) => Self::Int(i),
            Redis::Double(d) => Self::Double(d),
            Redis::Boolean(b) => Self::Bool(b),
            Redis::BulkString(b) => Self::Bytes(b),
            Redis::Okay => Self::Bytes(b"OK".to_vec()),
            Redis::SimpleString(s) | Redis::VerbatimString { text: s, .. } => Self::Bytes(s.into_bytes()),
            Redis::Set(items) | Redis::Array(items) => Self::Array(items.into_iter().map(Self::from).collect()),
            Redis::Map(items) => Self::Map(items.into_iter().map(|(k, v)| (k.into(), v.into())).collect()),
            Redis::Attribute { data, .. } => Self::from(*data),
            other => Self::Error(format!("unexpected Redis response: {other:?}")),
        }
    }
}
