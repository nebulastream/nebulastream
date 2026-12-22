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

use crate::invocation::SqlCommand;
use crate::sql_args::OutputFormat;
use crate::sql_input::{Script, read_scripts};
use anyhow::Context;
use nes_client::{Client, CoordinatorUrl, Error, ResultTable};
use std::env;
use std::ffi::OsStr;
use std::io::{self, IsTerminal, Write};
use tokio::runtime::Runtime;

const DEFAULT_COORDINATOR: &str = "http://127.0.0.1:7373";

fn resolve_coordinator(
    explicit: Option<CoordinatorUrl>,
    environment: Option<&OsStr>,
) -> anyhow::Result<CoordinatorUrl> {
    if let Some(url) = explicit {
        return Ok(url);
    }
    let Some(value) = environment else {
        return Ok(DEFAULT_COORDINATOR.parse()?);
    };
    value
        .to_str()
        .context("NES_COORDINATOR must be valid UTF-8")?
        .parse()
        .context("invalid NES_COORDINATOR")
}

pub(super) fn run(sql: SqlCommand) -> anyhow::Result<i32> {
    let url = resolve_coordinator(sql.coordinator, env::var_os("NES_COORDINATOR").as_deref())?;
    let client = Client::from_url(url)?;
    let runtime = Runtime::new().context("failed to create SQL client runtime")?;
    let scripts = read_scripts(sql.inputs, io::stdin());
    let mut execution = Execution {
        output: sql.output,
        stdout_is_terminal: io::stdout().is_terminal(),
        bail: sql.bail,
        failed: false,
    };
    runtime.block_on(for_each_statement(scripts, async |statement| {
        let reply = client.submit(statement).await;
        execution.handle_reply(reply, io::stdout().lock(), io::stderr().lock())
    }))?;
    Ok(i32::from(execution.failed))
}

#[derive(Default)]
struct Execution {
    output: OutputFormat,
    stdout_is_terminal: bool,
    bail: bool,
    failed: bool,
}

impl Execution {
    fn handle_reply(
        &mut self,
        reply: Result<ResultTable, Error>,
        stdout: impl Write,
        mut stderr: impl Write,
    ) -> anyhow::Result<()> {
        match reply {
            Ok(table) => self.output.write(&table, stdout, self.stdout_is_terminal),
            Err(error @ Error::Server { .. }) if !self.bail => {
                self.failed = true;
                writeln!(stderr, "Error: {error}")?;
                Ok(())
            }
            // A lost or malformed reply leaves the outcome unknown even without `--bail`.
            Err(error) => Err(error.into()),
        }
    }
}

/// An error from the callback stops execution before the next input opens.
async fn for_each_statement(
    scripts: impl Iterator<Item = anyhow::Result<Script>>,
    mut process: impl AsyncFnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    for script in scripts {
        for statement in script?.statements() {
            process(statement).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_input::SqlInput::{Inline, Stdin};

    #[test]
    fn resolves_only_the_highest_priority_address() -> anyhow::Result<()> {
        let explicit: CoordinatorUrl = "http://argument:7373".parse()?;
        let environment = OsStr::new("http://environment:1234");
        for value in [environment, OsStr::new("invalid")] {
            assert_eq!(
                resolve_coordinator(Some(explicit.clone()), Some(value))?,
                explicit
            );
        }
        assert_eq!(
            resolve_coordinator(None, Some(environment))?,
            "http://environment:1234".parse()?
        );
        assert_eq!(
            resolve_coordinator(None, None)?,
            "http://127.0.0.1:7373".parse()?
        );
        Ok(())
    }

    #[test]
    fn invalid_environment_does_not_fall_back_to_localhost() {
        for value in ["", "https://host"] {
            let error = resolve_coordinator(None, Some(OsStr::new(value))).unwrap_err();
            assert!(error.to_string().contains("NES_COORDINATOR"));
        }
    }

    #[tokio::test]
    async fn processes_every_statement_in_script_order() -> anyhow::Result<()> {
        let inputs = vec![Inline("A; B".into()), Inline("C".into())];
        let mut seen = Vec::new();
        for_each_statement(read_scripts(inputs, io::empty()), async |sql| {
            seen.push(sql.to_owned());
            Ok(())
        })
        .await?;
        assert_eq!(seen, ["A", "B", "C"]);
        Ok(())
    }

    #[tokio::test]
    async fn handler_error_stops_the_current_script_and_leaves_the_next_unread() {
        let scripts = read_scripts(vec![Inline("A; B".into())], io::empty())
            .chain(std::iter::once_with(|| panic!("read the next script")));
        let result = for_each_statement(scripts, async |sql| {
            assert_eq!(sql, "A");
            anyhow::bail!("stop")
        })
        .await;
        assert_eq!(result.unwrap_err().to_string(), "stop");
    }

    #[tokio::test]
    async fn invalid_stdin_stops_before_submitting_partial_sql() {
        let scripts = read_scripts(vec![Stdin], &b"SHOW WORKERS;\xff"[..]);
        let error = for_each_statement(scripts, async |_| panic!("unexpected statement"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stdin"));
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
    }

    fn server_error(code: Option<u16>) -> Error {
        Error::Server {
            status: 400u16.try_into().unwrap(),
            code,
            msg: "bad SQL".into(),
        }
    }

    #[test]
    fn successful_reply_does_not_clear_an_earlier_failure() -> anyhow::Result<()> {
        let mut execution = Execution {
            output: OutputFormat::Json,
            ..Execution::default()
        };
        let mut out = Vec::new();
        let mut errors = Vec::new();
        execution.handle_reply(Err(server_error(Some(4242))), &mut out, &mut errors)?;
        assert!(out.is_empty());
        assert_eq!(errors, b"Error: 400 Bad Request (NES 4242): bad SQL\n");
        let table = ResultTable {
            command: "SHOW WORKERS".into(),
            columns: vec![],
            rows: vec![],
        };
        execution.handle_reply(Ok(table), &mut out, &mut errors)?;
        assert!(execution.failed);
        assert!(!out.is_empty());
        Ok(())
    }

    #[test]
    fn bail_returns_the_error_for_the_caller_to_report_once() {
        let mut execution = Execution {
            bail: true,
            ..Execution::default()
        };
        let mut errors = Vec::new();
        let error = execution
            .handle_reply(Err(server_error(None)), io::sink(), &mut errors)
            .unwrap_err();
        assert_eq!(error.to_string(), "400 Bad Request: bad SQL");
        assert!(errors.is_empty());
    }

    #[test]
    fn malformed_replies_stop_submission_even_without_bail() {
        let mut execution = Execution::default();
        let error = Error::InvalidResponse {
            status: 200u16.try_into().unwrap(),
            source: serde_json::from_str::<ResultTable>("{}").unwrap_err(),
        };
        assert!(
            execution
                .handle_reply(Err(error), io::sink(), io::sink())
                .is_err()
        );
    }
}
