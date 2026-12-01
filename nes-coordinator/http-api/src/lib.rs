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
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use model::error::{CodedError, ErrorCode};
use model::statement::{Statement, StatementResult};
use request_handler::Client;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::sleep;

/// Chosen without measurement.
/// It is below the 10 seconds that `docker stop` waits before it kills the container.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Serves the HTTP API on `listener` until `shutdown` completes, then finishes the requests in flight.
///
/// A request that is still open after the grace period is cut off,
/// because a client that never finishes its request would otherwise keep the process alive.
pub async fn serve(
    listener: TcpListener,
    client: Client,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let stopping = Arc::new(Notify::new());
    let server = axum::serve(listener, router(client)).with_graceful_shutdown({
        let stopping = stopping.clone();
        async move {
            shutdown.await;
            stopping.notify_one();
        }
    });
    tokio::select! {
        result = server.into_future() => result,
        () = async {
            stopping.notified().await;
            sleep(SHUTDOWN_GRACE).await;
        } => Ok(()),
    }
}

/// The routes of the coordinator's HTTP API:
///
/// ```text
/// POST /sql      body: SQL as plain text
///                200   the result of the statement as JSON, e.g. {"Workers":[{"host_addr":"localhost:8080", ...}]}
///                400   {"code":2000,"msg":"invalid query syntax"}
///                500   {"code":9999,"msg":"coordinator shut down"}
/// GET  /health   200   with an empty body
/// ```
fn router(client: Client) -> Router {
    Router::new()
        .route("/sql", post(handle_sql))
        // A reply only shows that the process serves requests.
        // The handler does not check the coordinator behind it.
        .route("/health", get(|| async { StatusCode::OK }))
        .with_state(client)
}

async fn handle_sql(
    State(client): State<Client>,
    sql: String,
) -> Result<Json<StatementResult>, (StatusCode, Json<CodedError>)> {
    client
        .send(Statement::Sql(sql))
        .await
        .map(Json)
        .map_err(|error| error_reply(&error))
}

/// The code is the one of the classified cause, and the message is the whole error chain:
///
/// ```text
/// CodedError(2000, "near SELEC") with the context "failed to plan"  -> 400 {"code":2000,"msg":"failed to plan: near SELEC"}
/// CodedError(9999, "std::bad_alloc")                                -> 500 {"code":9999,"msg":"std::bad_alloc"}
/// anyhow!("coordinator shut down")                                  -> 500 {"code":9999,"msg":"coordinator shut down"}
/// ```
fn error_reply(error: &anyhow::Error) -> (StatusCode, Json<CodedError>) {
    let code = error
        .downcast_ref::<CodedError>()
        .map_or(ErrorCode::UnknownException, |failure| failure.code);
    // No layer classified a failure with the unknown code, so it is a server error.
    // Every other code is a client error, including the few that the client did not cause (catalog unavailable).
    let status = if code == ErrorCode::UnknownException {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::BAD_REQUEST
    };
    (status, Json(CodedError::new(code, format!("{error:#}"))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, anyhow};
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use axum::http::header::CONTENT_TYPE;
    use axum::response::Response;
    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;
    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use tower::ServiceExt;

    async fn post_sql(
        sql: &'static str,
        reply: anyhow::Result<StatementResult>,
    ) -> (Response, Statement) {
        let (sender, receiver) = async_channel::bounded(1);
        let request = Request::post("/sql").body(Body::from(sql)).unwrap();
        let (response, statement) =
            tokio::join!(router(Client::new(sender)).oneshot(request), async {
                let incoming = receiver.recv().await.unwrap();
                incoming.reply_to.send(reply).unwrap();
                incoming.statement
            });
        (response.unwrap(), statement)
    }

    async fn json_body(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn health_is_ok() {
        let (sender, _receiver) = async_channel::bounded(1);
        let request = Request::get("/health").body(Body::empty()).unwrap();
        let response = router(Client::new(sender)).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn sql_reply_is_the_statement_result_as_json() {
        let (response, statement) =
            post_sql("SHOW WORKERS", Ok(StatementResult::Workers(Vec::new()))).await;
        assert!(matches!(statement, Statement::Sql(sql) if sql == "SHOW WORKERS"));
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(json_body(response).await, json!({"Workers": []}));
    }

    #[tokio::test]
    async fn failed_sql_reply_is_the_coded_error_as_json() {
        let failure = anyhow!(CodedError::new(ErrorCode::InvalidQuerySyntax, "near SELEC"));
        let (response, _) = post_sql("SELEC", Err(failure)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(
            json_body(response).await,
            json!({"code": 2000, "msg": "near SELEC"})
        );
    }

    #[tokio::test]
    async fn sql_without_a_coordinator_is_an_internal_error() {
        let (sender, receiver) = async_channel::bounded(1);
        drop(receiver);
        let request = Request::post("/sql")
            .body(Body::from("SHOW WORKERS"))
            .unwrap();
        let response = router(Client::new(sender)).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            json_body(response).await,
            json!({"code": 9999, "msg": "coordinator shut down"})
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_does_not_wait_for_a_half_sent_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, _receiver) = async_channel::bounded(1);
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, Client::new(sender), async {
            let _ = stopped.await;
        }));
        let mut stalled = TcpStream::connect(address).await.unwrap();
        stalled.write_all(b"POST /sql HTTP/1.1\r\n").await.unwrap();
        sleep(Duration::from_millis(1)).await;

        stop.send(()).unwrap();
        // The clock is paused, so the hour passes at once and only bounds the test.
        timeout(Duration::from_secs(3600), server)
            .await
            .expect("the server should stop while a client has sent half a request")
            .unwrap()
            .unwrap();
    }

    #[test]
    fn coded_failure_is_a_bad_request() {
        let error = Err::<(), _>(CodedError::new(ErrorCode::InvalidQuerySyntax, "near SELEC"))
            .context("failed to plan the statement")
            .unwrap_err();
        let (status, Json(reply)) = error_reply(&error);
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply.code, ErrorCode::InvalidQuerySyntax);
        assert_eq!(reply.msg, "failed to plan the statement: near SELEC");
    }

    #[test]
    fn failure_without_a_code_is_an_internal_error() {
        let (status, Json(reply)) = error_reply(&anyhow!("coordinator shut down"));
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(reply.code, ErrorCode::UnknownException);
        assert_eq!(reply.msg, "coordinator shut down");
    }

    #[test]
    fn unknown_code_is_an_internal_error() {
        let error = anyhow!(CodedError::new(
            ErrorCode::UnknownException,
            "std::bad_alloc"
        ));
        let (status, Json(reply)) = error_reply(&error);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(reply.code, ErrorCode::UnknownException);
    }
}
