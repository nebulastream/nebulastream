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

//! Requests to the coordinator.
//! A request holds a [`statement`](crate::statement) or raw SQL.

use crate::statement::{Statement, StatementResult};
use anyhow::Result;
use std::fmt::Debug;
use tokio::sync::oneshot;

/// A statement for the coordinator, and the channel for its reply.
/// The reply channel is created together with the request so no caller can forget to supply one.
pub struct Request {
    pub statement: Statement,
    pub reply_to: oneshot::Sender<Result<StatementResult>>,
}

impl Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::result::Result<(), std::fmt::Error> {
        write!(f, "Request({:?})", self.statement)
    }
}

impl Request {
    pub fn new(input: Statement) -> (oneshot::Receiver<Result<StatementResult>>, Self) {
        let (tx, rx) = oneshot::channel();
        (
            rx,
            Self {
                statement: input,
                reply_to: tx,
            },
        )
    }
}
