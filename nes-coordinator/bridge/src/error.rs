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

//! How a failure crosses the boundary.
//! A failure in C++ reaches Rust as an exception whose message starts with the error code, and `coded` parses it.
//! A catalog failure during planning starts in Rust, passes through the C++ optimizer as an exception in the same form,
//! and returns to Rust as the error of the planning call.
//! A failure of a statement or a wait reaches a C++ frontend by value, as a code and a message.

use model::error::{CodedError, ErrorCode};
use model::query::query_fragment::QueryFragmentError;
use model::query::{Model as Query, QueryWithFragments};

use crate::coordinator::ffi;

/// Converts the exception of a C++ call into a failure with its error code.
/// The C++ side writes the message as `(<code>): <message>`.
/// A message without that prefix keeps its whole text and gets the code `UnknownException`.
pub fn coded(thrown: cxx::Exception) -> CodedError {
    let (code, msg) = thrown
        .what()
        .strip_prefix('(')
        .and_then(|rest| rest.split_once("): "))
        .and_then(|(code, msg)| Some((ErrorCode::from_code(code.parse().ok()?), msg)))
        .unwrap_or((ErrorCode::UnknownException, thrown.what()));
    CodedError::new(code, msg)
}

impl From<&anyhow::Error> for ffi::BridgeError {
    fn from(error: &anyhow::Error) -> Self {
        // The code comes from the classified cause and the message from the whole chain,
        // because the contexts around the cause say where the failure happened.
        // A failure that no layer classified gets the unknown code, because zero would read as success.
        let code = error
            .downcast_ref::<CodedError>()
            .map_or(ErrorCode::UnknownException, |failure| failure.code);
        Self {
            code: code as u16,
            msg: format!("{error:#}"),
        }
    }
}

impl From<&QueryFragmentError> for ffi::BridgeError {
    fn from(failure: &QueryFragmentError) -> Self {
        let (code, msg) = match failure {
            QueryFragmentError::Internal(failure) => (failure.code, &failure.msg),
            // A transport error means the worker was not reached, not that it reported a failure.
            // There is no code of the worker's to relay, so the unreachable code is used instead.
            QueryFragmentError::Transport { msg } => (ErrorCode::WorkerUnreachable, msg),
        };
        Self {
            code: code as u16,
            msg: msg.clone(),
        }
    }
}

/// The failure that ended a query.
/// The catalog derives it from the query's failed fragments, so the fallback applies only when none of them recorded an error.
pub(crate) fn query_failure(query: &Query) -> ffi::BridgeError {
    match &query.error {
        Some(failure) => (&failure.error).into(),
        None => ffi::BridgeError {
            code: ErrorCode::UnknownException as u16,
            msg: "query failed without a fragment error".to_string(),
        },
    }
}

pub(crate) fn query_failures(created: &QueryWithFragments) -> Vec<ffi::BridgeError> {
    let failures: Vec<_> = created
        .fragments
        .iter()
        .filter_map(|fragment| fragment.error.as_ref())
        .map(ffi::BridgeError::from)
        .collect();
    if failures.is_empty() {
        vec![query_failure(&created.query)]
    } else {
        failures
    }
}
