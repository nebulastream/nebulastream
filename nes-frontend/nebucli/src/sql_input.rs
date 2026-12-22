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

use crate::statement_splitter::StatementSplitter;
use anyhow::Context;
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SqlInput {
    Inline(String),
    File(PathBuf),
    Stdin,
}

pub(super) fn select_inputs(
    inputs: Vec<SqlInput>,
    stdin_is_terminal: bool,
) -> Option<Vec<SqlInput>> {
    if !inputs.is_empty() {
        return Some(inputs);
    }
    (!stdin_is_terminal).then(|| vec![SqlInput::Stdin])
}

#[derive(Debug)]
pub(super) struct Script(String);

impl Script {
    /// Each input ends its own script, even without a final semicolon.
    /// For example, `-c 'SHOW WORKERS' -c 'SHOW QUERIES'` sends two statements.
    pub(super) fn statements(&self) -> StatementSplitter<'_> {
        StatementSplitter::new(&self.0)
    }
}

/// Read each input on demand so that `--bail` can stop before opening the next file.
pub(super) fn read_scripts(
    inputs: Vec<SqlInput>,
    mut stdin: impl Read,
) -> impl Iterator<Item = anyhow::Result<Script>> {
    inputs.into_iter().map(move |input| {
        let text = match input {
            SqlInput::Inline(sql) => sql,
            SqlInput::File(path) => fs::read_to_string(&path)
                .with_context(|| format!("failed to read SQL file '{}'", path.display()))?,
            SqlInput::Stdin => {
                io::read_to_string(&mut stdin).context("failed to read SQL from stdin")?
            }
        };
        Ok(Script(text))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use SqlInput::{File, Inline, Stdin};

    #[test]
    fn reads_files_on_demand_and_keeps_inputs_separate() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("queries.sql");
        let inputs = vec![Inline("SELECT 'unfinished".into()), File(path.clone())];
        let mut stdin = "unused".as_bytes();
        {
            let mut scripts = read_scripts(inputs, &mut stdin);
            let first = scripts.next().unwrap()?;
            assert_eq!(
                first.statements().collect::<Vec<_>>(),
                ["SELECT 'unfinished"]
            );

            fs::write(path, "SHOW WORKERS; SHOW QUERIES")?;
            let second = scripts.next().unwrap()?;
            assert_eq!(
                second.statements().collect::<Vec<_>>(),
                ["SHOW WORKERS", "SHOW QUERIES"]
            );
            assert!(scripts.next().is_none());
        }
        assert_eq!(stdin, b"unused");
        Ok(())
    }

    #[test]
    fn reads_stdin_to_eof() -> anyhow::Result<()> {
        let stdin = "SELECT '温"
            .as_bytes()
            .chain("度';\nSHOW QUERIES".as_bytes());
        let script = read_scripts(vec![Stdin], stdin).next().unwrap()?;
        assert_eq!(
            script.statements().collect::<Vec<_>>(),
            ["SELECT '温度'", "SHOW QUERIES"]
        );
        Ok(())
    }

    #[test]
    fn reports_the_path_and_cause_of_a_file_error() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("missing.sql");
        let mut scripts = read_scripts(vec![File(path.clone())], io::empty());
        let error = scripts.next().unwrap().unwrap_err();
        assert!(error.to_string().contains(&path.display().to_string()));
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::NotFound
        );
        Ok(())
    }
}
