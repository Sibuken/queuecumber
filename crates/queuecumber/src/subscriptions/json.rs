//! Strict JSON decoding. Reject duplicate keys before materializing a map.
use super::{Error, Result};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::fmt;

pub const MAX_BODY: usize = 1024 * 1024;
pub const MAX_HEADERS: usize = 32 * 1024;
pub const MAX_ITEMS: usize = 65536;
pub const MAX_DEPTH: usize = 32;
pub const MAX_PLAN: usize = 256 * 1024;

struct Seed<'a> {
    left: &'a mut usize,
    depth: usize,
}
impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> std::result::Result<Value, D::Error> {
        if self.depth == 0 || *self.left == 0 {
            return Err(de::Error::custom("LimitExceeded"));
        }
        *self.left -= 1;
        d.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Seed<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("JSON")
    }
    fn visit_unit<E>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Value, E> {
        Ok(i64::try_from(v)
            .map_err(|_| E::custom("InvalidJson"))?
            .into())
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("InvalidJson"))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Value, A::Error> {
        let mut v = vec![];
        while let Some(x) = seq.next_element_seed(Seed {
            left: self.left,
            depth: self.depth - 1,
        })? {
            v.push(x)
        }
        Ok(Value::Array(v))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Value, A::Error> {
        let mut v = serde_json::Map::new();
        while let Some(k) = map.next_key::<String>()? {
            if v.contains_key(&k) {
                return Err(de::Error::custom("InvalidJson"));
            }
            let x = map.next_value_seed(Seed {
                left: self.left,
                depth: self.depth - 1,
            })?;
            v.insert(k, x);
        }
        Ok(Value::Object(v))
    }
}

pub fn parse(input: &[u8], depth: usize, path: &str) -> Result<Value> {
    // serde_json can otherwise silently widen an overflowing integer to f64.
    let mut i = 0;
    while i < input.len() {
        match input[i] {
            b'"' => {
                i += 1;
                while i < input.len() && input[i] != b'"' {
                    if input[i] == b'\\' {
                        i += 1
                    }
                    i += 1
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < input.len()
                    && matches!(input[i], b'0'..=b'9' | b'.' | b'E' | b'e' | b'-' | b'+')
                {
                    i += 1
                }
                let token = &input[start..i];
                if token.len() > 18
                    && !token.iter().any(|b| matches!(b, b'.' | b'E' | b'e'))
                    && std::str::from_utf8(token)
                        .ok()
                        .and_then(|n| n.parse::<i64>().ok())
                        .is_none()
                {
                    return Err(Error::new("InvalidJson", path));
                }
            }
            _ => i += 1,
        }
    }
    let mut de = serde_json::Deserializer::from_slice(input);
    let mut left = MAX_ITEMS + 1;
    Seed {
        left: &mut left,
        depth,
    }
    .deserialize(&mut de)
    .and_then(|v| de.end().map(|_| v))
    .map_err(|e| {
        Error::new(
            if e.to_string().starts_with("LimitExceeded") {
                "LimitExceeded"
            } else {
                "InvalidJson"
            },
            path,
        )
    })
}

pub fn size(value: &impl serde::Serialize, limit: usize, path: &str) -> Result<usize> {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(data.len())
                .ok_or(std::io::ErrorKind::FileTooLarge)?;
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(limit);
    serde_json::to_writer(&mut counter, value).map_err(|_| Error::new("LimitExceeded", path))?;
    Ok(limit - counter.0)
}
