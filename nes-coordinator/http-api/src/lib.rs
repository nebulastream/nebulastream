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

//! The HTTP routes of `nes-coordinator`.
//!
//! They are a separate crate, so that cargo can run unit tests for them:
//!
//! ```text
//! nes-coordinator      C++ `main`
//! └── server           options, startup   links the C++ bridge, builds only through CMake
//!     └── http_api     routes             links no C++, `cargo test` builds it
//! ```

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use model::statement::{Statement, StatementResult};
use request_handler::Client;

/// The routes of the coordinator's HTTP API:
///
/// ```text
/// POST /sql      body: SQL as plain text
///                200   the result of the statement as JSON, e.g. {"Workers":[{"host_addr":"localhost:8080", ...}]}
///                400   the error as plain text
/// ```
pub fn router(client: Client) -> Router {
    Router::new()
        .route("/sql", post(handle_sql))
        .with_state(client)
}

async fn handle_sql(
    State(client): State<Client>,
    sql: String,
) -> Result<Json<StatementResult>, (StatusCode, String)> {
    client
        .send(Statement::Sql(sql))
        .await
        .map(Json)
        .map_err(|err| (StatusCode::BAD_REQUEST, format!("{err:#}")))
}
