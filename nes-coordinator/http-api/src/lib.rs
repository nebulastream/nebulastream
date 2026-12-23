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

//! The HTTP routes of `nes-coordinator` and the loop that serves them.
//!
//! They are a separate crate, so that cargo can run unit tests for them:
//!
//! ```text
//! nes-coordinator      C++ `main`
//! └── server           options, startup, signals        links the C++ bridge, builds only through CMake
//!     └── http_api     routes, error replies, serving   links no C++, `cargo test` builds it
//! ```

use axum::extract::State;
use axum::extract::rejection::StringRejection;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use coordinator::Handle;
use model::error::{CodedError, ErrorCode};
use model::format::ResultTable;
use model::statement::Statement;
use serde_json::json;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout, timeout_at};

/// Chosen without measurement.
/// `docker stop` waits 10 seconds before it kills the container, and this value is below that.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Serves HTTP until `shutdown` completes or either service stops unexpectedly.
///
/// Pass the last coordinator handle so that closing HTTP also stops the coordinator.
/// Both services share one grace period because a client may never finish its request.
/// The function stops waiting when that period expires.
pub async fn serve(
    listener: TcpListener,
    coordinator: Handle,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let coordinator_stopped = coordinator.stopped();
    let (stop_http, signal) = oneshot::channel::<()>();
    let server = axum::serve(listener, router(coordinator))
        .with_graceful_shutdown(async move {
            let _ = signal.await;
        })
        .into_future();
    tokio::pin!(server, coordinator_stopped);

    tokio::select! {
        result = &mut coordinator_stopped => {
            drop(stop_http);
            let _ = timeout(SHUTDOWN_GRACE, server).await;
            result?;
            anyhow::bail!("coordinator stopped while HTTP was serving");
        }
        result = &mut server => {
            let _ = timeout(SHUTDOWN_GRACE, coordinator_stopped).await;
            result?;
            anyhow::bail!("HTTP server stopped unexpectedly");
        }
        () = shutdown => {}
    }

    // A stalled HTTP request can take the entire grace period.
    // Wait for both results so a coordinator failure still reaches the caller.
    drop(stop_http);
    let deadline = Instant::now() + SHUTDOWN_GRACE;
    let (http, coordinator) = tokio::join!(
        timeout_at(deadline, server),
        timeout_at(deadline, coordinator_stopped),
    );
    http.unwrap_or(Ok(()))?;
    coordinator.unwrap_or(Ok(()))
}

/// Only errors from the coordinator include a numeric NES code.
/// The router can reject a request before the coordinator sees it.
///
/// ```text
/// POST /sql      body: SQL as plain text
///                200   {"command":"SHOW WORKERS",
///                       "columns":[{"name":"name"},{"name":"host_addr"},{"name":"data_addr"},{"name":"max_operators"},
///                                  {"name":"config"},{"name":"current_state"},{"name":"desired_state"}],
///                       "rows":[]}
///                400   {"code":2000,"msg":"invalid query syntax"}
///                413   {"msg":"request body too large"}
///                500   {"code":9999,"msg":"coordinator shut down"}
/// GET  /health   200   with an empty body
/// ```
fn router(coordinator: Handle) -> Router {
    Router::new()
        .route("/sql", post(handle_sql))
        // A reply only shows that the process serves requests.
        // The handler does not check the coordinator behind it.
        .route("/health", get(|| async { StatusCode::OK }))
        .method_not_allowed_fallback(|| async {
            ApiError::Http(StatusCode::METHOD_NOT_ALLOWED, "method not allowed")
        })
        .fallback(|| async { ApiError::Http(StatusCode::NOT_FOUND, "route not found") })
        .with_state(coordinator)
}

async fn handle_sql(
    State(coordinator): State<Handle>,
    sql: Result<String, StringRejection>,
) -> Result<Json<ResultTable>, ApiError> {
    let result = coordinator.send(Statement::Sql(sql?)).await?;
    Ok(Json(ResultTable::from(&result)))
}

enum ApiError {
    Http(StatusCode, &'static str),
    Coordinator(CodedError),
}

impl From<StringRejection> for ApiError {
    fn from(rejection: StringRejection) -> Self {
        let status = rejection.status();
        let msg = match rejection {
            StringRejection::InvalidUtf8(_) => "invalid UTF-8",
            _ if status == StatusCode::PAYLOAD_TOO_LARGE => "request body too large",
            _ => "failed to read request body",
        };
        Self::Http(status, msg)
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        let code = error
            .downcast_ref::<CodedError>()
            .map_or(ErrorCode::UnknownException, |failure| failure.code);
        Self::Coordinator(CodedError::new(code, format!("{error:#}")))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Http(status, msg) => (status, Json(json!({ "msg": msg }))).into_response(),
            Self::Coordinator(error) => (derive_status(error.code), Json(error)).into_response(),
        }
    }
}

/// Only a code that the client causes and can fix gets a 4xx status.
/// Any other code is a server error, so a code added later is never reported as the client's fault.
const fn derive_status(code: ErrorCode) -> StatusCode {
    match code {
        ErrorCode::InvalidConfigParameter
        | ErrorCode::InvalidQuerySyntax
        | ErrorCode::CannotInferSchema
        | ErrorCode::FieldNotFound
        | ErrorCode::FieldAlreadyExists
        | ErrorCode::DifferentFieldTypeExpected
        | ErrorCode::CannotInferStamp
        | ErrorCode::UnsupportedQuery
        | ErrorCode::QueryInvalid
        | ErrorCode::TypeInferenceException
        | ErrorCode::InvalidIdentifier
        | ErrorCode::InvalidLiteral
        | ErrorCode::InvalidStatement
        | ErrorCode::UnknownWindowType
        | ErrorCode::UnknownFunctionType
        | ErrorCode::UnknownSinkType
        | ErrorCode::UnknownSourceType
        | ErrorCode::UnknownAggregationType
        | ErrorCode::UnknownDataType
        | ErrorCode::UnknownInputFormatterType
        | ErrorCode::UnknownOutputFormatterType => StatusCode::BAD_REQUEST,
        ErrorCode::UnknownSourceName
        | ErrorCode::UnknownSinkName
        | ErrorCode::UnknownModelName
        | ErrorCode::UnknownWorker => StatusCode::NOT_FOUND,
        ErrorCode::SourceAlreadyExists
        | ErrorCode::SinkAlreadyExists
        | ErrorCode::ModelAlreadyExists
        | ErrorCode::WorkerAlreadyExists
        | ErrorCode::QueryAlreadyRegistered => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use axum::http::header::{ALLOW, CONTENT_TYPE};
    use axum::http::request::Builder;
    use model::statement::StatementResult;
    use serde_json::Value;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;
    use tokio::time::sleep;
    use tower::ServiceExt;

    async fn post_sql(
        sql: &'static str,
        reply: anyhow::Result<StatementResult>,
    ) -> (Response, Statement) {
        let (handle, mut receiver) = coordinator::testing::channel();
        let request = Request::post("/sql").body(Body::from(sql)).unwrap();
        let (response, statement) = tokio::join!(router(handle).oneshot(request), async {
            let incoming = receiver.recv().await.unwrap();
            incoming.reply_to.send(reply).unwrap();
            incoming.statement
        });
        (response.unwrap(), statement)
    }

    async fn json_body(response: Response) -> Value {
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn without_coordinator(request: Builder, body: impl Into<Body>) -> Response {
        let (handle, receiver) = coordinator::testing::channel();
        drop(receiver);
        let request = request.body(body.into()).unwrap();
        router(handle).oneshot(request).await.unwrap()
    }

    #[tokio::test]
    async fn health_is_ok() {
        let response = without_coordinator(Request::get("/health"), ()).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn sql_replies_statement_result() {
        let result = StatementResult::Workers(Vec::new());
        let table = json!(ResultTable::from(&result));
        let (response, statement) = post_sql("SHOW WORKERS", Ok(result)).await;
        assert!(matches!(statement, Statement::Sql(sql) if sql == "SHOW WORKERS"));
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json_body(response).await, table);
    }

    #[tokio::test]
    async fn failed_sql_replies_coded_error() {
        let failure = anyhow!(CodedError::new(ErrorCode::InvalidQuerySyntax, "near SELEC"))
            .context("failed to plan the statement");
        let (response, _) = post_sql("SELEC", Err(failure)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            json_body(response).await,
            json!({"code": 2000, "msg": "failed to plan the statement: near SELEC"})
        );
    }

    #[tokio::test]
    async fn http_errors_omit_nes_code() {
        let oversized = vec![b'a'; 2 * 1024 * 1024 + 1];
        for (request, body, status, msg) in [
            (Request::post("/sql"), vec![0xff], 400, "invalid UTF-8"),
            (
                Request::post("/sql"),
                oversized,
                413,
                "request body too large",
            ),
            (Request::get("/unknown"), vec![], 404, "route not found"),
        ] {
            let response = without_coordinator(request, body).await;
            assert_eq!(response.status(), status);
            assert_eq!(json_body(response).await, json!({"msg": msg}));
        }
    }

    #[tokio::test]
    async fn method_not_allowed() {
        for (request, allow) in [
            (Request::get("/sql"), "POST"),
            (Request::post("/health"), "GET,HEAD"),
        ] {
            let response = without_coordinator(request, ()).await;
            assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(response.headers()[ALLOW], allow);
            assert_eq!(
                json_body(response).await,
                json!({"msg": "method not allowed"})
            );
        }
    }

    #[tokio::test]
    async fn no_coordinator_is_internal_error() {
        let response = without_coordinator(Request::post("/sql"), "SHOW WORKERS").await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            json_body(response).await,
            json!({"code": 9999, "msg": "coordinator shut down"})
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_skips_half_sent_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (handle, _receiver) = coordinator::testing::channel();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, handle, async {
            let _ = stopped.await;
        }));
        let mut stalled = TcpStream::connect(address).await.unwrap();
        stalled.write_all(b"POST /sql HTTP/1.1\r\n").await.unwrap();
        sleep(Duration::from_millis(1)).await;

        stop.send(()).unwrap();
        // The clock is paused, so the hour takes no real time and only bounds the test.
        timeout(Duration::from_secs(3600), server)
            .await
            .expect("the server should stop while a client has sent half a request")
            .unwrap()
            .unwrap();
    }

    #[test]
    fn status_follows_the_code() {
        for (code, status) in [
            (ErrorCode::InvalidStatement, 400),
            (ErrorCode::CannotInferSchema, 400),
            (ErrorCode::CannotInferStamp, 400),
            (ErrorCode::UnknownSourceType, 400),
            (ErrorCode::UnknownSinkName, 404),
            (ErrorCode::QueryAlreadyRegistered, 409),
            (ErrorCode::QueryCompilerError, 500),
            (ErrorCode::WorkerUnreachable, 500),
            (ErrorCode::CatalogUnavailable, 500),
            (ErrorCode::UnknownException, 500),
        ] {
            assert_eq!(derive_status(code), status, "{code:?}");
        }
    }
}
