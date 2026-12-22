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

//! Submit SQL statements to a running `nes-coordinator`.

use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Map, Value};
use url::Url;

pub struct Client {
    http: reqwest::Client,
    endpoint: Url,
}

/// The order of `columns` determines the display order, even when `rows` is empty.
#[derive(Debug, Deserialize)]
pub struct ResultTable {
    pub command: String,
    pub columns: Vec<Column>,
    pub rows: Vec<Map<String, Value>>,
}

#[derive(Debug, Deserialize)]
pub struct Column {
    pub name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid coordinator URL: {0}")]
    InvalidUrl(String),
    #[error("coordinator request failed: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("{status}: {msg}")]
    Server {
        status: StatusCode,
        code: Option<u16>,
        msg: String,
    },
    #[error("invalid coordinator response ({status}): {source}")]
    InvalidResponse {
        status: StatusCode,
        source: serde_json::Error,
    },
}

#[derive(Deserialize)]
struct ServerError {
    // The HTTP router can reject a request before the coordinator assigns a NES code.
    code: Option<u16>,
    msg: String,
}

impl Client {
    /// Validates the address without contacting the coordinator.
    pub fn new(url: &str) -> Result<Self, Error> {
        const SQL_ROUTE: &str = "sql";
        let mut endpoint = Url::parse(url).map_err(|e| Error::InvalidUrl(e.to_string()))?;
        if endpoint.scheme() != "http" {
            return Err(Error::InvalidUrl("expected an http:// URL".into()));
        }
        endpoint.set_path(&format!(
            "{}/{SQL_ROUTE}",
            endpoint.path().trim_end_matches('/')
        ));

        // Keep retries disabled until we decide which layer should own the retry policy.
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self { http, endpoint })
    }

    pub async fn submit(&self, sql: &str) -> Result<ResultTable, Error> {
        let response = self
            .http
            .post(self.endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(sql.to_owned())
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        decode_response(status, &body)
    }
}

fn decode_response(status: StatusCode, body: &[u8]) -> Result<ResultTable, Error> {
    let invalid = |source| Error::InvalidResponse { status, source };
    if status.is_success() {
        return serde_json::from_slice(body).map_err(invalid);
    }
    let ServerError { code, msg } = serde_json::from_slice(body).map_err(invalid)?;
    Err(Error::Server { status, code, msg })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn column_order_is_independent_of_rows() {
        let worker = json!({"config": {"threads": 2}, "max_operators": null, "name": "W1"});
        for rows in [json!([]), json!([worker])] {
            let body = json!({
                "command": "SHOW WORKERS",
                "columns": [{"name": "name"}, {"name": "max_operators"}, {"name": "config"}],
                "rows": rows,
            });
            let table = decode_response(StatusCode::OK, body.to_string().as_bytes()).unwrap();
            let columns: Vec<_> = table.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(table.command, "SHOW WORKERS");
            assert_eq!(columns, ["name", "max_operators", "config"]);
            assert_eq!(json!(table.rows), rows);
        }
    }

    #[test]
    fn server_errors_preserve_unknown_and_absent_codes() {
        let body = br#"{"code":4242,"msg":"bad SQL"}"#;
        assert!(matches!(
            decode_response(StatusCode::BAD_REQUEST, body),
            Err(Error::Server { status: StatusCode::BAD_REQUEST, code: Some(4242), msg })
                if msg == "bad SQL"
        ));

        let body = br#"{"msg":"too large"}"#;
        assert!(matches!(
            decode_response(StatusCode::PAYLOAD_TOO_LARGE, body),
            Err(Error::Server { status: StatusCode::PAYLOAD_TOO_LARGE, code: None, msg })
                if msg == "too large"
        ));
    }

    #[test]
    fn malformed_replies_keep_the_http_status() {
        for (status, body) in [(StatusCode::OK, "{}"), (StatusCode::BAD_GATEWAY, "offline")] {
            let error = decode_response(status, body.as_bytes()).unwrap_err();
            assert!(matches!(error, Error::InvalidResponse { status: s, .. } if s == status));
        }
    }

    #[test]
    fn invalid_address_fails_before_submission() {
        for url in ["localhost", "file:///tmp/catalog"] {
            assert!(matches!(Client::new(url), Err(Error::InvalidUrl(_))));
        }
    }
}
