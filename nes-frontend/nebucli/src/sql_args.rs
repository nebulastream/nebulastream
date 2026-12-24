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

use crate::sql_input::SqlInput;
use clap::{ArgMatches, Args, ValueEnum};
use nes_client::CoordinatorUrl;
use std::path::PathBuf;

#[derive(Args, Default, PartialEq)]
pub(super) struct SqlArgs {
    #[command(flatten)]
    pub(super) inputs: InputArgs,

    /// Print each result as text (default) or JSON
    ///
    /// Indent JSON on a terminal and write one line per result to pipes and files.
    #[arg(long)]
    pub(super) output: Option<OutputFormat>,

    /// Stop at the first statement error
    ///
    /// By default, continue after statement errors and exit nonzero if any statement failed.
    #[arg(long)]
    pub(super) bail: bool,

    /// HTTP URL of the coordinator (defaults to NES_COORDINATOR or http://127.0.0.1:7373)
    #[arg(long, value_name = "URL")]
    pub(super) coordinator: Option<CoordinatorUrl>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub(super) enum OutputFormat {
    #[default]
    Text,
    Json,
}

#[derive(Args, Default, PartialEq)]
pub(super) struct InputArgs {
    /// Execute SQL from the command line
    #[arg(short = 'c', value_name = "SQL", allow_hyphen_values = true)]
    commands: Vec<String>,

    /// Read SQL from a file
    #[arg(short = 'f', value_name = "PATH", allow_hyphen_values = true)]
    files: Vec<PathBuf>,
}

impl InputArgs {
    pub(super) fn in_order(self, matches: &ArgMatches) -> Vec<SqlInput> {
        // clap groups values by option, so only their positions preserve the input order.
        // For `-c A -f B -c C`, clap gives us commands [(2, A), (6, C)] and files [(4, B)].
        let positions = |id| matches.indices_of(id).unwrap_or_default();
        let commands = positions("commands").zip(self.commands.into_iter().map(SqlInput::Inline));
        let files = positions("files").zip(self.files.into_iter().map(SqlInput::File));
        let mut inputs: Vec<_> = commands.chain(files).collect();
        inputs.sort_unstable_by_key(|(index, _)| *index);
        inputs.into_iter().map(|(_, input)| input).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::SqlInput::{File, Inline};
    use super::*;
    use crate::invocation::Invocation;
    use clap::FromArgMatches;

    fn parse(args: &[&str]) -> Result<(SqlArgs, ArgMatches), clap::Error> {
        let matches = Invocation::command()
            .try_get_matches_from(std::iter::once("nes-cli").chain(args.iter().copied()))?;
        Ok((SqlArgs::from_arg_matches(&matches)?, matches))
    }

    #[test]
    fn preserves_values_that_start_with_a_hyphen() {
        let query = "-- comment\nSHOW WORKERS";
        let (sql, matches) = parse(&["-c", query, "-f", "--bail"]).unwrap();
        assert!(!sql.bail);
        assert_eq!(
            sql.inputs.in_order(&matches),
            [Inline(query.into()), File("--bail".into())]
        );
    }

    #[test]
    fn rejects_unknown_output_formats() {
        assert!(parse(&["--output", "xml"]).is_err());
    }

    #[test]
    fn rejects_malformed_and_non_http_coordinator_urls() {
        for url in ["localhost", "http://host:65536", "https://host"] {
            assert!(parse(&["--coordinator", url]).is_err(), "{url}");
        }
    }
}
