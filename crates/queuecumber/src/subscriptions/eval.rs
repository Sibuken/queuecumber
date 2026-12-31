use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use compile::{Node, Op, version};
use std::cmp::Ordering;

#[derive(Debug, PartialEq)]
pub(super) enum V {
    Missing,
    Bytes(Vec<u8>),
    Json(Value),
}
impl V {
    pub fn json(self, path: &str) -> Result<Value> {
        match self {
            Self::Json(v) => Ok(v),
            _ => Err(mismatch(path)),
        }
    }
    fn boolean(&self, p: &str) -> Result<bool> {
        match self {
            Self::Json(Value::Bool(b)) => Ok(*b),
            _ => Err(mismatch(p)),
        }
    }
    fn text(&self, p: &str) -> Result<&str> {
        match self {
            Self::Json(Value::String(s)) => Ok(s),
            _ => Err(mismatch(p)),
        }
    }
    pub fn id(self, code: &'static str, path: &str) -> Result<String> {
        match self {
            V::Json(Value::String(s)) if s.len() > 1024 => Err(Error::new("LimitExceeded", path)),
            V::Json(Value::String(s)) if !s.is_empty() && !s.contains('\0') => Ok(s),
            _ => Err(Error::new(code, path)),
        }
    }
}
fn mismatch(path: &str) -> Error {
    Error::new("TypeMismatch", path)
}
fn lookup<'a>(value: &'a Value, key: &Value, p: &str) -> Result<Option<&'a Value>> {
    match (value, key) {
        (Value::Object(m), Value::String(s)) => Ok(m.get(s)),
        (Value::Array(a), Value::Number(n)) => Ok(n.as_u64().and_then(|i| a.get(i as usize))),
        _ => Err(mismatch(p)),
    }
}

// The compiler limits expression depth. Keep pending field selections on
// that same call stack so a lookup does not allocate a path per message.
struct Field<'a> {
    key: &'a Value,
    path: &'a str,
    next: Option<&'a Field<'a>>,
}

fn select(mut value: &Value, mut fields: Option<&Field>, bytes: &mut usize) -> Result<V> {
    while let Some(field) = fields {
        let Some(next) = lookup(value, field.key, field.path)? else {
            return Ok(V::Missing);
        };
        // Charge all logical intermediate copies to preserve v1 limits.
        *bytes -= json::size(next, *bytes, field.path)?;
        value = next;
        fields = field.next;
    }
    Ok(V::Json(value.clone()))
}

const BYTE_BUDGET: usize = 8 * 1024 * 1024;
const VISIT_BUDGET: usize = 8192;

// The live reader uses the zero-sized observer. Only the offline command
// records intermediate stages and nested parse costs.
pub(super) trait Observer {
    fn enter(&mut self, _index: usize, _stage: &'static str) {}
    fn parse(&mut self, _bytes: usize) {}
    fn reuse(&mut self, _visits: usize) {}
    fn reason(&mut self, _reason: &'static str) {}
    fn branch(&mut self, _node: &Node, _yes: bool) {}
}
impl Observer for () {}

struct Decoded {
    value: Value,
    bytes: usize,
    visits: usize,
}

pub(super) struct Context<'a, T = ()> {
    pub input: &'a Value,
    pub observer: T,
    pub repeated_parse: Option<u16>,
    decoded: Option<Decoded>,
    bytes: usize,
    visits: usize,
}
impl<'a> Context<'a> {
    pub fn new(input: &'a Value) -> Result<Self> {
        Self::observe(input, ())
    }
}
impl<'a, T: Observer> Context<'a, T> {
    pub fn observe(input: &'a Value, observer: T) -> Result<Self> {
        let id = input["source_id"].as_str().filter(|s| valid_name(s));
        if id.is_none() {
            return Err(Error::new("InvalidId", "source_id"));
        }
        if let Some(h) = input.get("headers") {
            json::size(h, json::MAX_HEADERS, "headers")?;
            if !h
                .as_object()
                .is_some_and(|o| o.values().all(Value::is_array))
            {
                return Err(mismatch("headers"));
            }
        }
        let body = input.get("body").ok_or_else(|| mismatch("body"))?;
        json::size(body, json::MAX_BODY, "body")?;
        if let Some(m) = input.get("metadata") {
            json::size(m, 8192, "metadata")?;
        }
        Ok(Self {
            input,
            observer,
            repeated_parse: None,
            decoded: None,
            bytes: BYTE_BUDGET,
            visits: VISIT_BUDGET,
        })
    }
    pub fn usage(&self) -> (usize, usize) {
        (VISIT_BUDGET - self.visits, BYTE_BUDGET - self.bytes)
    }
    fn charge(&mut self, n: usize, p: &str) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_sub(n)
            .ok_or_else(|| Error::new("LimitExceeded", p))?;
        Ok(())
    }
    fn binary(&mut self, encoded: &str, path: &str, error: &'static str) -> Result<V> {
        self.charge(encoded.len(), path)?;
        STANDARD
            .decode(encoded)
            .map(V::Bytes)
            .map_err(|_| Error::new(error, path))
    }
    fn copy(&mut self, v: &Value, p: &str) -> Result<V> {
        self.charge(json::size(v, self.bytes, p)?, p)?;
        Ok(V::Json(v.clone()))
    }
    fn parse(&mut self, n: &Node, fields: Option<&Field>) -> Result<V> {
        let repeated = self.repeated_parse == Some(n.parse_id);
        // Keep v1's logical charges. Near either limit, evaluating normally
        // preserves the exact failing node and the original error path.
        if repeated
            && let Some(hit) = &self.decoded
            && self.bytes >= hit.bytes
            && self.visits >= hit.visits
        {
            self.bytes -= hit.bytes;
            self.visits -= hit.visits;
            self.observer.reuse(hit.visits);
            return select(&hit.value, fields, &mut self.bytes);
        }
        let (bytes, visits) = (self.bytes, self.visits);
        let raw = match self.eval(&n.args[0])? {
            V::Bytes(b) => b,
            V::Json(Value::String(s)) => s.into_bytes(),
            _ => return Err(mismatch(&n.path)),
        };
        self.charge(raw.len(), &n.path)?;
        self.observer.parse(raw.len());
        let value = json::parse(&raw, json::MAX_DEPTH, &n.path)?;
        if !repeated {
            return if fields.is_none() {
                Ok(V::Json(value))
            } else {
                select(&value, fields, &mut self.bytes)
            };
        }
        drop(raw);
        let cached = self.decoded.insert(Decoded {
            value,
            bytes: bytes - self.bytes,
            visits: visits - self.visits,
        });
        select(&cached.value, fields, &mut self.bytes)
    }
    pub fn eval(&mut self, n: &Node) -> Result<V> {
        self.resolve(n, None)
    }
    fn resolve(&mut self, n: &Node, fields: Option<&Field>) -> Result<V> {
        use Op::*;
        self.visits = self
            .visits
            .checked_sub(1)
            .ok_or_else(|| Error::new("LimitExceeded", &n.path))?;
        // Follow lazy branches to the input or decoded envelope before
        // materializing the selected leaf.
        if n.op == Lit {
            self.charge(n.literal_bytes as usize, &n.path)?;
            return select(&n.data, fields, &mut self.bytes);
        }
        if n.op == Get {
            let field = Field {
                key: &n.args[1].data,
                path: &n.path,
                next: fields,
            };
            return self.resolve(&n.args[0], Some(&field));
        }
        if n.op == IfElse {
            let yes = self.eval(&n.args[0])?.boolean(&n.path)?;
            self.observer.branch(n, yes);
            return self.resolve(&n.args[if yes { 1 } else { 2 }], fields);
        }
        let p = n.path.as_str();
        if n.op == Path {
            let mut v = self.input;
            for key in n.data.as_array().unwrap() {
                let Some(x) = lookup(v, key, p)? else {
                    return Ok(V::Missing);
                };
                v = x;
            }
            if n.data[0] == "headers"
                && let Some(s) = v["$binary"].as_str()
            {
                let binary = self.binary(s, p, "TypeMismatch")?;
                if let Some(key) = fields {
                    return Err(mismatch(key.path));
                }
                return Ok(binary);
            }
            if fields.is_none() {
                return self.copy(v, p);
            }
            self.charge(json::size(v, self.bytes, p)?, p)?;
            return select(v, fields, &mut self.bytes);
        }
        if n.op == ParseJson {
            return self.parse(n, fields);
        }
        let Some(key) = fields else {
            return self.value(n);
        };
        match self.value(n)? {
            V::Missing => Ok(V::Missing),
            x => select(&x.json(key.path)?, fields, &mut self.bytes),
        }
    }
    fn value(&mut self, n: &Node) -> Result<V> {
        use Op::*;
        let p = n.path.as_str();
        let a = &n.args;
        match n.op {
            Array | Object => {
                let mut out = if n.op == Object { json!({}) } else { json!([]) };
                for (i, c) in a.iter().enumerate() {
                    let v = self.eval(c)?.json(&c.path)?;
                    if let Some(arr) = out.as_array_mut() {
                        arr.push(v)
                    } else {
                        out[n.data[i].as_str().unwrap()] = v
                    }
                }
                return Ok(V::Json(out));
            }
            Concat => {
                let mut s = String::new();
                for c in a {
                    let x = self.eval(c)?;
                    let t = x.text(p)?;
                    self.charge(t.len(), p)?;
                    s.push_str(t)
                }
                return Ok(V::Json(s.into()));
            }
            Coalesce => {
                for c in a {
                    let x = self.eval(c)?;
                    if !matches!(x, V::Missing | V::Json(Value::Null)) {
                        return Ok(x);
                    }
                }
                return Ok(V::Json(Value::Null));
            }
            _ => (),
        }
        let x = self.eval(&a[0])?;
        let result = match n.op {
            Exists => Value::Bool(x != V::Missing),
            IsObject => Value::Bool(matches!(x, V::Json(Value::Object(_)))),
            IsString => Value::Bool(matches!(x, V::Json(Value::String(_)))),
            IsNull => Value::Bool(x == V::Json(Value::Null)),
            Not => Value::Bool(!x.boolean(p)?),
            And => Value::Bool(x.boolean(p)? && self.eval(&a[1])?.boolean(p)?),
            Or => Value::Bool(x.boolean(p)? || self.eval(&a[1])?.boolean(p)?),
            Default => {
                return if x == V::Missing {
                    self.eval(&a[1])
                } else {
                    Ok(x)
                };
            }
            Require => {
                match x {
                    V::Missing => self.observer.reason("missing"),
                    V::Json(Value::Null) => self.observer.reason("null"),
                    _ => return Ok(x),
                }
                return Err(Error::new("Required", p));
            }
            First => {
                return match x.json(p)? {
                    Value::Array(v) => Ok(v.into_iter().next().map_or(V::Missing, V::Json)),
                    _ => Err(mismatch(p)),
                };
            }
            Length => match x.json(p)? {
                Value::Array(v) => v.len().into(),
                Value::String(s) => s.chars().count().into(),
                _ => return Err(mismatch(p)),
            },
            DecodeBase64 => return self.binary(x.text(p)?, p, "InvalidBase64"),
            AsBool | AsString | AsFloat | AsInt => cast(x, n.op, p)?,
            Upper | Lower => {
                let s = x.text(p)?;
                self.charge(s.len() * 3, p)?;
                Value::String(if n.op == Upper {
                    s.to_uppercase()
                } else {
                    s.to_lowercase()
                })
            }
            Replace | Split => {
                let s = x.text(p)?;
                let sep = a[1].data.as_str().unwrap();
                let count = s.matches(sep).count();
                if n.op == Replace {
                    let new = a[2].data.as_str().unwrap();
                    self.charge(s.len() - count * sep.len() + count * new.len(), p)?;
                    s.replace(sep, new).into()
                } else {
                    if count >= json::MAX_ITEMS {
                        return Err(Error::new("LimitExceeded", p));
                    }
                    self.charge(s.len() + count * std::mem::size_of::<Value>(), p)?;
                    Value::Array(s.split(sep).map(Value::from).collect())
                }
            }
            VersionMatches => {
                let (major, minor) =
                    version(x.text(p)?, false).ok_or_else(|| Error::new("InvalidVersion", p))?;
                let (m, k) = version(a[1].data.as_str().unwrap(), true).unwrap();
                Value::Bool(major == m && (k.is_none() || minor == k))
            }
            _ => Value::Bool(compare(n.op, x, self.eval(&a[1])?, p)?),
        };
        Ok(V::Json(result))
    }
}
fn compare(op: Op, x: V, y: V, p: &str) -> Result<bool> {
    use Op::*;
    if x == V::Missing || y == V::Missing {
        return Ok(false);
    }
    match op {
        Eq => Ok(x == y),
        Ne => Ok(x != y),
        StartsWith => Ok(x.text(p)?.starts_with(y.text(p)?)),
        In | Contains => {
            let (container, item) = if op == In { (y, x) } else { (x, y) };
            match container {
                V::Json(Value::Array(v)) => Ok(v.contains(&item.json(p)?)),
                V::Json(Value::String(s)) if op == Contains => Ok(s.contains(item.text(p)?)),
                _ => Err(mismatch(p)),
            }
        }
        _ => {
            let (x, y) = (x.json(p)?, y.json(p)?);
            let ord = match (&x, &y) {
                (Value::String(a), Value::String(b)) => a.cmp(b),
                _ if x.is_i64() && y.is_i64() => x.as_i64().cmp(&y.as_i64()),
                _ if x.is_f64() && y.is_f64() => x
                    .as_f64()
                    .partial_cmp(&y.as_f64())
                    .ok_or_else(|| mismatch(p))?,
                _ => return Err(mismatch(p)),
            };
            Ok(matches!(
                (op, ord),
                (Lt | Le, Ordering::Less)
                    | (Gt | Ge, Ordering::Greater)
                    | (Le | Ge, Ordering::Equal)
            ))
        }
    }
}
fn cast(x: V, op: Op, p: &str) -> Result<Value> {
    use Op::*;
    let bad = || Error::new("InvalidCast", p);
    if op == AsString {
        return match x {
            V::Bytes(v) => String::from_utf8(v).map(Value::String).map_err(|_| bad()),
            V::Json(v @ Value::String(_)) => Ok(v),
            V::Json(v @ (Value::Bool(_) | Value::Number(_))) => Ok(Value::String(v.to_string())),
            _ => Err(bad()),
        };
    }
    // Deserialize only the requested scalar. A collection in a string must
    // never cause an intermediate JSON tree to be allocated by a cast.
    match (op, x) {
        (AsInt, V::Json(v)) if v.is_i64() => Ok(v),
        (AsBool, V::Json(v)) if v.is_boolean() => Ok(v),
        (AsFloat, V::Json(Value::Number(n))) => n.as_f64().map(Value::from).ok_or_else(bad),
        (op, V::Json(Value::String(s))) if s.trim() == s => {
            match op {
                // serde_json treats negative zero as a float, retain the SDK's integer zero.
                AsInt if s == "-0" => Ok(Value::from(0)),
                AsInt => serde_json::from_str::<i64>(&s).map(Value::from),
                AsBool => serde_json::from_str::<bool>(&s).map(Value::from),
                AsFloat => serde_json::from_str::<f64>(&s).map(Value::from),
                _ => return Err(bad()),
            }
            .map_err(|_| bad())
        }
        _ => Err(bad()),
    }
}
