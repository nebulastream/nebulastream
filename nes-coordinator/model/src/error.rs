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

use sea_orm::{DbErr, RuntimeErr};
use serde::{Deserialize, Serialize};
use std::fmt::Display;

include!(concat!(env!("OUT_DIR"), "/error_code.rs"));

/// A failure with an error code from `ExceptionDefinitions.inc`, for use as the typed cause of an `anyhow::Error`.
/// A failure without a code reaches the client as `UnknownException`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{msg}")]
pub struct CodedError {
    #[serde(with = "code_number")]
    pub code: ErrorCode,
    pub msg: String,
}

impl CodedError {
    pub fn new(code: ErrorCode, msg: impl Display) -> Self {
        Self {
            code,
            msg: msg.to_string(),
        }
    }
}

mod code_number {
    use super::ErrorCode;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(code: &ErrorCode, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u16(*code as u16)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ErrorCode, D::Error> {
        u16::deserialize(deserializer).map(ErrorCode::from_code)
    }
}

/// Chooses the error code for a rejected catalog write based on the constraint violation.
pub fn catalog_write(
    duplicate: ErrorCode,
    missing_reference: ErrorCode,
) -> impl Fn(DbErr) -> anyhow::Error {
    move |err| {
        let reported = match &err {
            DbErr::Exec(RuntimeErr::SqlxError(sqlx_err))
            | DbErr::Query(RuntimeErr::SqlxError(sqlx_err))
            | DbErr::Conn(RuntimeErr::SqlxError(sqlx_err)) => sqlx_err.as_database_error(),
            _ => None,
        };
        let code = match reported {
            Some(reported) if reported.is_unique_violation() => duplicate,
            Some(reported) if reported.is_foreign_key_violation() => missing_reference,
            _ => ErrorCode::CatalogWriteRejected,
        };
        anyhow::Error::new(CodedError::new(code, err))
    }
}

/// Like `anyhow::bail!`, but the error is a `CodedError`.
#[macro_export]
macro_rules! coded_bail {
    ($code:expr, $($arg:tt)*) => {
        return Err(::anyhow::Error::new($crate::error::CodedError::new(
            $code,
            format!($($arg)*),
        )))
    };
}

#[cfg(test)]
pub(crate) fn code_of<T>(result: anyhow::Result<T>) -> Option<ErrorCode> {
    let error = result.err()?;
    error.downcast_ref::<CodedError>().map(|coded| coded.code)
}

#[cfg(test)]
mod tests {
    use super::ErrorCode;

    /// The numbers are the contract with C++, so a few are pinned.
    #[test]
    fn codes_match_shared_list() {
        assert_eq!(ErrorCode::PlacementFailure as u16, 2300);
        assert_eq!(ErrorCode::CatalogUnavailable as u16, 6000);
        assert_eq!(ErrorCode::CatalogWriteRejected as u16, 6001);
        assert_eq!(ErrorCode::UnknownException as u16, 9999);
        assert_eq!(ErrorCode::from_code(4242), ErrorCode::UnknownException);
    }
}
