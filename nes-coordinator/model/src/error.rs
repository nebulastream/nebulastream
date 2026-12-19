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

use sea_orm::{DbErr, RuntimeErr, SqlxError};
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

/// A connection failure means the catalog is unavailable.
/// Only the caller can tell which error code fits a duplicate key or a missing reference.
pub fn catalog_write(
    duplicate: ErrorCode,
    missing_reference: ErrorCode,
) -> impl Fn(DbErr) -> anyhow::Error {
    use SqlxError::{Database, Io, PoolClosed, PoolTimedOut, Tls, WorkerCrashed};

    move |err| {
        let cause = match &err {
            DbErr::Exec(RuntimeErr::SqlxError(cause))
            | DbErr::Query(RuntimeErr::SqlxError(cause))
            | DbErr::Conn(RuntimeErr::SqlxError(cause)) => Some(cause),
            _ => None,
        };
        let code = match (cause, &err) {
            (Some(Database(db)), _) if db.is_unique_violation() => duplicate,
            (Some(Database(db)), _) if db.is_foreign_key_violation() => missing_reference,
            (Some(Io(_) | Tls(_) | PoolClosed | PoolTimedOut | WorkerCrashed), _)
            | (_, DbErr::Conn(_) | DbErr::ConnectionAcquire(_)) => ErrorCode::CatalogUnavailable,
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
    use super::{CodedError, ErrorCode, catalog_write};
    use sea_orm::{ConnAcquireErr, DbErr, RuntimeErr, SqlxError};
    use std::io::ErrorKind;

    #[test]
    fn catalog_write_distinguishes_connection_loss_from_rejection() {
        let classify = catalog_write(ErrorCode::QueryAlreadyRegistered, ErrorCode::UnknownWorker);
        let code = |err| classify(err).downcast::<CodedError>().unwrap().code;
        let exec = |cause| DbErr::Exec(RuntimeErr::SqlxError(cause));
        for err in [
            DbErr::ConnectionAcquire(ConnAcquireErr::ConnectionClosed),
            DbErr::ConnectionAcquire(ConnAcquireErr::Timeout),
            DbErr::Conn(RuntimeErr::Internal("disconnected".into())),
            exec(SqlxError::Io(ErrorKind::BrokenPipe.into())),
            exec(SqlxError::Tls("handshake failed".into())),
            exec(SqlxError::PoolClosed),
            exec(SqlxError::PoolTimedOut),
            DbErr::Query(RuntimeErr::SqlxError(SqlxError::WorkerCrashed)),
        ] {
            assert_eq!(code(err), ErrorCode::CatalogUnavailable);
        }
        for err in [DbErr::RecordNotUpdated, exec(SqlxError::RowNotFound)] {
            assert_eq!(code(err), ErrorCode::CatalogWriteRejected);
        }
    }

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
