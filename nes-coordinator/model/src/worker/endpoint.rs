/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

use anyhow::{Result, ensure};
use sea_orm::sea_query::{ArrayType, Nullable, StringLen, ValueType, ValueTypeErr};
use sea_orm::{ColIdx, ColumnType, DbErr, QueryResult, TryFromU64, TryGetError, TryGetable, Value};
use std::fmt;
use std::net::IpAddr;
use std::str::FromStr;

#[cfg(any(test, feature = "testing"))]
pub const DEFAULT_HOST_PORT: u16 = 8080;
#[cfg(any(test, feature = "testing"))]
pub const DEFAULT_DATA_PORT: u16 = 9090;

/// A worker's advertised address in the form used for catalog comparisons.
/// DNS case is insignificant, but a trailing dot can change how a host resolves.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NetworkAddr {
    host: String,
    port: u16,
}

impl NetworkAddr {
    pub fn new(host: impl Into<String>, port: u16) -> Result<Self> {
        ensure!(port != 0, "Port cannot be zero");
        let mut host = host.into();
        if let Ok(ip) = host.parse::<IpAddr>() {
            ensure!(
                !ip.to_canonical().is_unspecified(),
                "Cannot advertise an unspecified IP address"
            );
            host = ip.to_string();
        } else {
            let name = host.strip_suffix('.').unwrap_or(&host);
            ensure!(hostname_validator::is_valid(name), "Invalid hostname");
            // DNS allows numeric labels, so a malformed IPv4 address such as 192.0.2.999 would pass.
            let looks_like_ipv4 = name.split('.').count() == 4
                && name.bytes().all(|b| b.is_ascii_digit() || b == b'.');
            ensure!(!looks_like_ipv4, "Invalid IPv4 address");
            host.make_ascii_lowercase();
        }
        Ok(Self { host, port })
    }

    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }
}

impl fmt::Display for NetworkAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Bracket IPv6 literals so the host/port separator stays unambiguous.
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

impl FromStr for NetworkAddr {
    type Err = String;

    /// Accepts `localhost:8080`, `1.2.3.4:9090` and `[::1]:8080`.
    /// IPv6 literals require brackets because `::1:8080` could be an address without a port.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (host, port_str) = s.rsplit_once(':').ok_or("Missing port separator")?;
        let host = if host.contains(':') {
            host.strip_prefix('[')
                .and_then(|host| host.strip_suffix(']'))
                .ok_or("IPv6 addresses require brackets")?
        } else {
            host
        };
        if !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err("Expected a numeric port".to_string());
        }
        let port = port_str.parse::<u16>().map_err(|e| e.to_string())?;
        NetworkAddr::new(host, port).map_err(|e| e.to_string())
    }
}

impl serde::Serialize for NetworkAddr {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> serde::Deserialize<'de> for NetworkAddr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

impl From<NetworkAddr> for Value {
    fn from(val: NetworkAddr) -> Self {
        Value::String(Some(Box::new(val.to_string())))
    }
}

impl TryGetable for NetworkAddr {
    fn try_get_by<I: ColIdx>(res: &QueryResult, index: I) -> Result<Self, TryGetError> {
        let s: String = res.try_get_by_nullable(index)?;
        s.parse()
            .map_err(|e| TryGetError::DbErr(DbErr::Custom(format!("Parse error: {}", e))))
    }
}

impl ValueType for NetworkAddr {
    fn try_from(v: Value) -> Result<Self, ValueTypeErr> {
        match v {
            Value::String(Some(x)) => x.parse().map_err(|_| ValueTypeErr),
            _ => Err(ValueTypeErr),
        }
    }

    fn type_name() -> String {
        "NetworkAddr".to_string()
    }

    fn array_type() -> ArrayType {
        ArrayType::String
    }

    fn column_type() -> ColumnType {
        ColumnType::String(StringLen::None)
    }
}

impl Nullable for NetworkAddr {
    fn null() -> Value {
        Value::String(None)
    }
}

impl TryFromU64 for NetworkAddr {
    fn try_from_u64(_n: u64) -> Result<Self, DbErr> {
        Err(DbErr::Custom("NetworkAddr is not numeric".to_owned()))
    }
}

#[cfg(any(test, feature = "testing"))]
impl proptest::arbitrary::Arbitrary for NetworkAddr {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        use proptest::prelude::*;
        let host = prop_oneof![
            Just("localhost".to_string()),
            (1..=u32::MAX).prop_map(|ip| std::net::Ipv4Addr::from(ip).to_string()),
            "[a-z][a-z0-9]{0,9}".prop_map(String::from),
            (0..=0xffffu16, 0..=0xffffu16).prop_map(|(a, b)| format!("2001:db8::{a:x}:{b:x}")),
        ];
        (host, 1024..65535u16)
            .prop_map(|(host, port)| {
                NetworkAddr::new(host, port).expect("proptest inputs are valid")
            })
            .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::NetworkAddr;

    #[test]
    fn canonical_addresses_round_trip() {
        for (input, canonical) in [
            ("localhost:8080", "localhost:8080"),
            ("Worker-1.Example.org:8080", "worker-1.example.org:8080"),
            ("Worker-1.Example.org.:8080", "worker-1.example.org.:8080"),
            ("1.2.3.4:9090", "1.2.3.4:9090"),
            ("[::1]:8080", "[::1]:8080"),
            ("[2001:0DB8:0:0::1]:443", "[2001:db8::1]:443"),
        ] {
            let addr: NetworkAddr = input.parse().unwrap();
            assert_eq!(addr.to_string(), canonical);
            assert_eq!(addr, canonical.parse().unwrap());
        }
    }

    #[test]
    fn rejects_malformed_addresses() {
        for s in [
            "0.0.0.0:80",
            "[::]:80",
            "[::ffff:0.0.0.0]:80",
            "192.0.2.999:80",
            "worker-1_bad:80",
            "[localhost]:80",
            "fe80::1",
            "::1:8080",
            "[[a]:80",
            "[a:b]:80",
            ":8080",
            "host:0",
            "host:+80",
            "[::1",
            "[::1]80",
            "localhost",
            "host:x",
            "host:65536",
        ] {
            assert!(s.parse::<NetworkAddr>().is_err(), "{s}");
        }
    }
}
