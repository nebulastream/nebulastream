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

//! A SQL identifier crosses the boundary to the C++ planner in its SQL form, and the catalog stores it in its canonical form.
//! The forms can differ in quoting, but a name from the catalog parses to the same identifier:
//!
//! | SQL text | planner writes | catalog stores | catalog writes |
//! |----------|----------------|----------------|----------------|
//! | `foo`    | `FOO`          | `FOO`          | `FOO`          |
//! | `"Foo"`  | `"Foo"`        | `Foo`          | `"Foo"`        |
//! | `"FOO"`  | `"FOO"`        | `FOO`          | `FOO`          |
//!
//! A client can create a catalog object without going through the SQL parser,
//! so the statements hold every name in a type that cannot be built from an invalid name.

use crate::error::{CodedError, ErrorCode};
use sea_orm::sea_query::Nullable;
use sea_orm::{DbErr, DeriveValueType, TryFromU64, Value};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value as Json;
use std::fmt;
use std::str::FromStr;

/// A SQL identifier in the canonical form for the catalog's comparisons and keys.
/// It mirrors the C++ identifier in `nes-common/src/Identifiers/Identifier.cpp`, and both parse the same SQL text.
/// A change to the parsing rules on one side must be made on the other side too,
/// together with the tests here and in `nes-common/tests/UnitTests/IdentifierTest.cpp`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, DeriveValueType)]
pub struct Identifier(String);

impl Identifier {
    /// Upper-cases an unquoted name per ASCII byte and keeps the case of a quoted one.
    pub fn parse(sql: &str) -> Result<Self, CodedError> {
        let invalid = |reason: &str| {
            CodedError::new(
                ErrorCode::InvalidIdentifier,
                format!("identifier '{sql}' {reason}"),
            )
        };
        match (sql.starts_with('"'), sql.ends_with('"')) {
            _ if sql.is_empty() => Err(CodedError::new(
                ErrorCode::InvalidIdentifier,
                "an identifier cannot be empty",
            )),
            _ if sql.contains('.') => Err(invalid("contains a dot")),
            (true, _) if sql.len() <= 2 => Err(invalid("is only quotes")),
            (true, true) => Ok(Self(sql[1..sql.len() - 1].to_string())),
            (true, false) => Err(invalid("starts with a quote but does not end with one")),
            (false, true) => Err(invalid("ends with a quote but does not start with one")),
            (false, false) => Ok(Self(sql.to_ascii_uppercase())),
        }
    }

    pub fn canonical(&self) -> &str {
        &self.0
    }

    /// Quotes the name only where the bare text would parse to a different name.
    pub fn to_sql(&self) -> String {
        let canonical = &self.0;
        let bare = *canonical == canonical.to_ascii_uppercase()
            && !canonical.starts_with('"')
            && !canonical.ends_with('"');
        if bare {
            canonical.clone()
        } else {
            format!("\"{canonical}\"")
        }
    }
}

impl FromStr for Identifier {
    type Err = CodedError;

    fn from_str(sql: &str) -> Result<Self, CodedError> {
        Self::parse(sql)
    }
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_sql())
    }
}

impl Serialize for Identifier {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_sql())
    }
}

impl<'de> Deserialize<'de> for Identifier {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[cfg(any(test, feature = "testing"))]
impl proptest::arbitrary::Arbitrary for Identifier {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        use proptest::strategy::Strategy;
        "[^.]{1,12}".prop_map(Self).boxed()
    }
}

impl Nullable for Identifier {
    fn null() -> Value {
        Value::String(None)
    }
}

impl TryFromU64 for Identifier {
    fn try_from_u64(_: u64) -> Result<Self, DbErr> {
        Err(DbErr::ConvertFromU64("Identifier"))
    }
}

/// A case-sensitive catalog key that can be a full hostname such as `Edge-1.example.org`.
/// SQL, registration and placement must all use the same spelling.
#[derive(Clone, Debug, PartialEq, Eq, Hash, DeriveValueType, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct WorkerName(String);

impl WorkerName {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl TryFrom<String> for WorkerName {
    type Error = CodedError;

    fn try_from(name: String) -> Result<Self, CodedError> {
        if name.len() > 255
            || !name.starts_with(|c: char| c.is_ascii_alphanumeric())
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(CodedError::new(
                ErrorCode::InvalidIdentifier,
                "worker name must match [A-Za-z0-9][A-Za-z0-9._-]{0,254}",
            ));
        }
        Ok(Self(name))
    }
}

impl FromStr for WorkerName {
    type Err = CodedError;

    fn from_str(name: &str) -> Result<Self, CodedError> {
        name.to_owned().try_into()
    }
}

impl fmt::Display for WorkerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(any(test, feature = "testing"))]
impl proptest::arbitrary::Arbitrary for WorkerName {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;

    fn arbitrary_with((): ()) -> Self::Strategy {
        use proptest::strategy::Strategy;
        "[A-Za-z0-9][A-Za-z0-9._-]{0,20}".prop_map(Self).boxed()
    }
}

impl TryFromU64 for WorkerName {
    fn try_from_u64(_: u64) -> Result<Self, DbErr> {
        Err(DbErr::ConvertFromU64("WorkerName"))
    }
}

/// Stores each field name in its SQL form, so two spellings of one name give the same JSON.
/// The rest of a field stays as it is, because only the planner reads it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Json", into = "Json")]
pub struct Schema(Json);

impl TryFrom<Json> for Schema {
    type Error = CodedError;

    fn try_from(mut schema: Json) -> Result<Self, CodedError> {
        if let Some(fields) = schema.as_array_mut() {
            for field in fields {
                if let Some(Json::String(sql)) = field.get_mut("name") {
                    *sql = Identifier::parse(sql)?.to_sql();
                }
            }
        }
        Ok(Self(schema))
    }
}

impl From<Schema> for Json {
    fn from(schema: Schema) -> Self {
        schema.0
    }
}

impl PartialEq<Schema> for Json {
    fn eq(&self, schema: &Schema) -> bool {
        *self == schema.0
    }
}

/// The planner's resolved connector configuration.
/// The descriptor defines the name of each JSON field.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Config(Json);

impl From<Json> for Config {
    fn from(config: Json) -> Self {
        Self(config)
    }
}

impl From<Config> for Json {
    fn from(config: Config) -> Self {
        config.0
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, Identifier, Schema, WorkerName};
    use crate::error::ErrorCode;
    use proptest::prelude::*;
    use serde_json::{Value as Json, json};

    #[test]
    fn resolved_config_keeps_descriptor_keys() {
        let resolved = json!({"pluginConfig": {"pluginData": {"receiverQueueSize": 8}}});
        let config: Config = serde_json::from_value(resolved.clone()).unwrap();
        assert_eq!(Json::from(config), resolved);
    }

    #[test]
    fn worker_names_keep_their_spelling() {
        for name in [
            "edge",
            "Edge",
            "EDGE",
            "Edge-1.example.org.",
            "sensor_gateway",
            &"1".repeat(255),
        ] {
            let key: WorkerName = name.parse().unwrap();
            assert_eq!(key.to_string(), name);
            assert_eq!(serde_json::to_value(&key).unwrap(), name);
            assert_eq!(
                serde_json::from_value::<WorkerName>(json!(name)).unwrap(),
                key
            );
        }
        for name in [
            "",
            "_edge",
            "-edge",
            ".edge",
            "Edge A",
            "é",
            "a\n",
            r#""Edge""#,
            &"a".repeat(256),
        ] {
            assert_eq!(
                name.parse::<WorkerName>().unwrap_err().code,
                ErrorCode::InvalidIdentifier,
                "{name:?}"
            );
            assert!(serde_json::from_value::<WorkerName>(json!(name)).is_err());
        }
    }

    #[test]
    fn shared_cases() {
        for (sql, canonical, written) in [
            ("foo", "FOO", "FOO"),
            ("Foo", "FOO", "FOO"),
            ("FOO", "FOO", "FOO"),
            ("\"FOO\"", "FOO", "FOO"),
            ("\"Foo\"", "Foo", "\"Foo\""),
            ("a\"b", "A\"B", "A\"B"),
            ("\"\"x\"", "\"x", "\"\"x\""),
        ] {
            let identifier = Identifier::parse(sql).unwrap();
            assert_eq!(identifier.canonical(), canonical, "{sql}");
            assert_eq!(identifier.to_sql(), written, "{sql}");
            assert_eq!(Identifier::parse(written).unwrap(), identifier, "{sql}");
        }
        for invalid in ["", "a.b", "\"", "\"\"", "\"a", "a\""] {
            let error = Identifier::parse(invalid).unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidIdentifier, "{invalid}");
        }
    }

    #[test]
    fn serde_sql_form() {
        let quoted = Identifier::parse("\"field\"").unwrap();
        let unquoted = Identifier::parse("field").unwrap();
        assert_eq!(serde_json::to_value(&quoted).unwrap(), json!("\"field\""));
        assert_eq!(serde_json::to_value(&unquoted).unwrap(), json!("FIELD"));
        assert_eq!(
            serde_json::from_value::<Identifier>(json!("\"field\"")).unwrap(),
            quoted
        );
        assert_eq!(
            serde_json::from_value::<Identifier>(json!("FIELD")).unwrap(),
            unquoted
        );
        assert!(serde_json::from_value::<Identifier>(json!("A.B")).is_err());
    }

    proptest! {
        #[test]
        fn sql_form_round_trip(identifier: Identifier) {
            prop_assert_eq!(Identifier::parse(&identifier.to_sql()).unwrap(), identifier);
        }
    }

    #[test]
    fn one_spelling_per_name() {
        let schema = Schema::try_from(
            json!([{"name": "\"A\"", "dataType": [3, false]}, {"name": "\"Mixed\""}, {"name": "ts"}]),
        );
        assert_eq!(
            Json::from(schema.unwrap()),
            json!([{"name": "A", "dataType": [3, false]}, {"name": "\"Mixed\""}, {"name": "TS"}])
        );
        assert!(Schema::try_from(json!([{"name": "A.B"}])).is_err());
    }
}
