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

//! A name crosses the boundary to the C++ planner in its SQL form, and the catalog stores it in its canonical form.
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

/// Each option name is rewritten to its SQL form at every level, as each field name of a schema is.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Json", into = "Json")]
pub struct Config(Json);

impl Config {
    fn normalize(config: Json) -> Result<Json, CodedError> {
        match config {
            Json::Object(options) => options
                .into_iter()
                .map(|(name, value)| {
                    Ok((Identifier::parse(&name)?.to_sql(), Self::normalize(value)?))
                })
                .collect::<Result<_, CodedError>>()
                .map(Json::Object),
            value => Ok(value),
        }
    }
}

impl TryFrom<Json> for Config {
    type Error = CodedError;

    fn try_from(config: Json) -> Result<Self, CodedError> {
        Self::normalize(config).map(Self)
    }
}

impl From<Config> for Json {
    fn from(config: Config) -> Self {
        config.0
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, Identifier, Schema};
    use crate::error::ErrorCode;
    use proptest::prelude::*;
    use serde_json::{Value as Json, json};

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
        let config = Config::try_from(
            json!({"\"TYPE\"": "CSV", "OUTPUT_FORMATTER": {"field_delimiter": ","}}),
        );
        assert_eq!(
            Json::from(config.unwrap()),
            json!({"TYPE": "CSV", "OUTPUT_FORMATTER": {"FIELD_DELIMITER": ","}})
        );
        assert!(Schema::try_from(json!([{"name": "A.B"}])).is_err());
        assert!(Config::try_from(json!({"A.B": "x"})).is_err());
    }
}
