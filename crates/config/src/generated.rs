//! livekit-server's generated configuration flags: every scalar config key
//! is also a `--section.key` flag and a `LIVEKIT_SECTION_KEY` environment
//! variable (dots become underscores), and both override the YAML.

use sonic_rs::{JsonContainerTrait, JsonValueMutTrait, JsonValueTrait, Value};

use crate::{Config, ConfigError};

/// Value kind of a generated key (from the default config).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    String,
    /// an optional setting without default (parsed as a YAML scalar)
    Any,
}

#[derive(Debug, Clone)]
pub struct Key {
    /// dotted YAML path, e.g. `rtc.force_tcp`
    pub name: String,
    pub kind: Kind,
    /// default as text (`None` when it is empty/unset)
    pub default: Option<String>,
}

impl Key {
    /// `LIVEKIT_RTC_FORCE_TCP`
    pub fn env_var(&self) -> String {
        format!("LIVEKIT_{}", self.name.replace('.', "_").to_ascii_uppercase())
    }
}

/// Keys that are base flags in livekit-server, so no generated flag exists.
const BASE_FLAG_NAMES: &[&str] = &["region"];

/// Every generated key, sorted by name.
pub fn generated_keys() -> Vec<Key> {
    let Ok(tree) = sonic_rs::to_value(&Config::default()) else { return Vec::new() };
    let mut out = Vec::new();
    walk(&tree, "", &mut out);
    out.retain(|k| !BASE_FLAG_NAMES.contains(&k.name.as_str()));
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn walk(v: &Value, prefix: &str, out: &mut Vec<Key>) {
    let Some(obj) = v.as_object() else { return };
    for (k, child) in obj.iter() {
        let name = if prefix.is_empty() { k.to_owned() } else { format!("{prefix}.{k}") };
        if child.is_object() {
            walk(child, &name, out);
        } else if child.is_array() {
            // lists are not generated (as in livekit-server)
        } else if let Some(b) = child.as_bool() {
            out.push(Key { name, kind: Kind::Bool, default: Some(b.to_string()) });
        } else if child.is_f64() {
            out.push(Key { name, kind: Kind::Float, default: child.as_f64().map(|f| f.to_string()) });
        } else if child.is_number() {
            let d = child.as_i64().map(|i| i.to_string()).or_else(|| child.as_u64().map(|u| u.to_string()));
            out.push(Key { name, kind: Kind::Int, default: d });
        } else if let Some(s) = child.as_str() {
            out.push(Key { name, kind: Kind::String, default: (!s.is_empty()).then(|| s.to_owned()) });
        } else {
            out.push(Key { name, kind: Kind::Any, default: None });
        }
    }
}

/// Go `strconv.ParseBool`.
pub fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

impl Config {
    /// Apply `(key, value)` overrides (generated flags and env vars).
    pub fn apply_overrides(&mut self, overrides: &[(String, String)]) -> Result<(), ConfigError> {
        if overrides.is_empty() {
            return Ok(());
        }
        let keys = generated_keys();
        let mut tree = sonic_rs::to_value(&*self).map_err(|e| ConfigError::Invalid(e.to_string()))?;
        for (name, raw) in overrides {
            let key = keys.iter().find(|k| &k.name == name).ok_or_else(|| ConfigError::Invalid(format!("unknown flag --{name}")))?;
            let bad = || ConfigError::Invalid(format!("invalid value {raw:?} for flag --{name}"));
            let value: Value = match key.kind {
                Kind::Bool => Value::from(parse_bool(raw).ok_or_else(bad)?),
                Kind::Int => {
                    if let Ok(i) = raw.parse::<i64>() {
                        Value::from(i)
                    } else {
                        Value::from(raw.parse::<u64>().map_err(|_| bad())?)
                    }
                }
                Kind::Float => Value::new_f64(raw.parse::<f64>().map_err(|_| bad())?).ok_or_else(bad)?,
                Kind::String => Value::from(raw.as_str()),
                Kind::Any => {
                    if let Some(b) = parse_bool(raw) {
                        Value::from(b)
                    } else if let Ok(i) = raw.parse::<i64>() {
                        Value::from(i)
                    } else if let Some(f) = raw.parse::<f64>().ok().and_then(Value::new_f64) {
                        f
                    } else {
                        Value::from(raw.as_str())
                    }
                }
            };
            let mut node = &mut tree;
            let parts: Vec<&str> = name.split('.').collect();
            for (i, part) in parts.iter().enumerate() {
                let obj = node.as_object_mut().ok_or_else(bad)?;
                if i + 1 == parts.len() {
                    obj.insert(part, value);
                    break;
                }
                node = obj.get_mut(part).ok_or_else(bad)?;
            }
        }
        *self = sonic_rs::from_value(&tree).map_err(|e| ConfigError::Invalid(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_overrides() {
        let keys = generated_keys();
        let k = keys.iter().find(|k| k.name == "rtc.force_tcp").unwrap();
        assert_eq!((k.kind, k.env_var().as_str()), (Kind::Bool, "LIVEKIT_RTC_FORCE_TCP"));
        assert!(keys.iter().any(|k| k.name == "redis.address" && k.kind == Kind::String));
        assert!(keys.iter().any(|k| k.name == "room.empty_timeout" && k.kind == Kind::Int));
        assert!(!keys.iter().any(|k| k.name == "region"), "a base flag");
        // the default config survives the round trip
        let mut c = Config::default();
        let before = format!("{c:?}");
        c.apply_overrides(&[("rtc.force_tcp".into(), "false".into())]).unwrap();
        assert_eq!(format!("{c:?}"), before);
        c.apply_overrides(&[
            ("rtc.force_tcp".into(), "true".into()),
            ("redis.address".into(), "10.0.0.1:6379".into()),
            ("redis.tls.enabled".into(), "true".into()),
            ("redis.tls.server_name".into(), "cache.example.org".into()),
            ("room.empty_timeout".into(), "42".into()),
            ("rtc.udp_port".into(), "9000-9010".into()),
            ("psrpc.timeout".into(), "7s".into()),
        ])
        .unwrap();
        assert!(c.rtc.force_tcp);
        assert!(c.redis.tls.enabled);
        assert_eq!(c.redis.tls.server_name, "cache.example.org");
        assert_eq!(c.redis.address, "10.0.0.1:6379");
        assert_eq!(c.room.empty_timeout, 42);
        assert_eq!((c.rtc.udp_port.start, c.rtc.udp_port.end), (9000, 9010));
        assert_eq!(c.psrpc.timeout, std::time::Duration::from_secs(7));
        assert!(c.apply_overrides(&[("room.empty_timeout".into(), "x".into())]).is_err());
        assert!(c.apply_overrides(&[("nope.key".into(), "1".into())]).is_err());
    }
}
