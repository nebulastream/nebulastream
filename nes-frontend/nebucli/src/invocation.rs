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

use crate::Cli;
use crate::sql_args::{OutputFormat, SqlArgs};
use crate::sql_input::{SqlInput, select_inputs};
use clap::{ArgMatches, Args, CommandFactory, FromArgMatches, error::ErrorKind};
use nes_client::CoordinatorUrl;

pub(super) enum Invocation {
    Legacy(Cli),
    Sql(SqlCommand),
}

pub(super) struct SqlCommand {
    pub(super) inputs: Vec<SqlInput>,
    pub(super) output: OutputFormat,
    pub(super) bail: bool,
    pub(super) coordinator: Option<CoordinatorUrl>,
}

impl Invocation {
    pub(super) fn command() -> clap::Command {
        // With redirected stdin, a SQL invocation needs no arguments.
        let command = Cli::command()
            .subcommand_required(false)
            .arg_required_else_help(false)
            .after_help(concat!(
                "SQL inputs run in argument order. Without a subcommand, -c or -f, ",
                "nes-cli reads SQL from redirected stdin.\n\n",
                "Example: nes-cli --output json -c 'SHOW WORKERS'",
            ));
        SqlArgs::augment_args(command)
    }

    pub(super) fn from_matches(
        matches: &ArgMatches,
        stdin_is_terminal: bool,
    ) -> Result<Self, clap::Error> {
        let sql = SqlArgs::from_arg_matches(matches)?;
        let has_command = matches.subcommand().is_some();
        if has_command || matches.contains_id("setup") {
            if sql != SqlArgs::default() {
                return Err(Self::command().error(
                    ErrorKind::ArgumentConflict,
                    "SQL options cannot be combined with --setup or a subcommand",
                ));
            }
            if !has_command {
                return Err(Self::command().error(
                    ErrorKind::MissingSubcommand,
                    "--setup requires a subcommand",
                ));
            }
            return Ok(Self::Legacy(Cli::from_arg_matches(matches)?));
        }

        let inputs =
            select_inputs(sql.inputs.in_order(matches), stdin_is_terminal).ok_or_else(|| {
                Self::command().error(
                    ErrorKind::MissingRequiredArgument,
                    "provide SQL with -c, -f or redirected stdin, or specify a subcommand",
                )
            })?;
        Ok(Self::Sql(SqlCommand {
            inputs,
            output: sql.output.unwrap_or_default(),
            bail: sql.bail,
            coordinator: sql.coordinator,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Action, Command};

    fn parse(args: &[&str], stdin_is_terminal: bool) -> Result<Invocation, clap::Error> {
        let matches = Invocation::command()
            .try_get_matches_from(std::iter::once("nes-cli").chain(args.iter().copied()))?;
        Invocation::from_matches(&matches, stdin_is_terminal)
    }

    #[test]
    fn explicit_inputs_take_precedence_over_stdin() {
        for (args, expected) in [
            (["-c", "status"], SqlInput::Inline("status".into())),
            (["-f", "-"], SqlInput::File("-".into())),
        ] {
            let Invocation::Sql(sql) = parse(&args, false).unwrap() else {
                panic!("expected SQL for {args:?}");
            };
            assert_eq!(sql.inputs, [expected]);
        }
    }

    #[test]
    fn preserves_input_order_and_duplicates_at_a_terminal() {
        let args = [
            "-f", "z.sql", "-c", "B", "--output", "text", "-c", "A", "-f", "a.sql", "-f", "a.sql",
        ];
        let Invocation::Sql(sql) = parse(&args, true).unwrap() else {
            panic!("expected SQL");
        };
        assert_eq!(
            sql.inputs,
            [
                SqlInput::File("z.sql".into()),
                SqlInput::Inline("B".into()),
                SqlInput::Inline("A".into()),
                SqlInput::File("a.sql".into()),
                SqlInput::File("a.sql".into()),
            ]
        );
        assert_eq!(sql.output, OutputFormat::Text);
    }

    #[test]
    fn redirected_stdin_uses_sql_defaults() {
        let Invocation::Sql(sql) = parse(&[], false).unwrap() else {
            panic!("expected SQL");
        };
        assert_eq!(sql.inputs, [SqlInput::Stdin]);
        assert_eq!(sql.output, OutputFormat::Text);
        assert!(!sql.bail);
        assert_eq!(sql.coordinator, None);
    }

    #[test]
    fn applies_sql_options_to_redirected_stdin() {
        let args = [
            "--debug",
            "--output",
            "json",
            "--bail",
            "--coordinator",
            "http://coordinator:7373",
        ];
        let Invocation::Sql(sql) = parse(&args, false).unwrap() else {
            panic!("expected SQL");
        };
        assert_eq!(sql.inputs, [SqlInput::Stdin]);
        assert_eq!(sql.output, OutputFormat::Json);
        assert!(sql.bail);
        assert_eq!(
            sql.coordinator,
            Some("http://coordinator:7373".parse().unwrap())
        );
    }

    #[test]
    fn missing_input_at_a_terminal_is_a_usage_error() {
        for args in [&[][..], &["--output", "json"]] {
            let error = parse(args, true).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
            assert_eq!(error.exit_code(), 2);
            assert!(error.to_string().contains("Usage:"));
        }
    }

    #[test]
    fn setup_and_trailing_arguments_belong_to_start() {
        let Invocation::Legacy(cli) =
            parse(&["-d", "-s", "-", "start", "query", "--bail"], false).unwrap()
        else {
            panic!("expected start");
        };
        assert!(cli.debug);
        assert_eq!(cli.setup.as_deref(), Some("-"));
        assert!(
            matches!(cli.command, Action::Query(Command::Start { queries, .. })
            if queries == ["query", "--bail"])
        );
    }

    #[test]
    fn legacy_commands_ignore_redirected_stdin() {
        assert!(matches!(
            parse(&["reset"], false),
            Ok(Invocation::Legacy(Cli {
                command: Action::Reset,
                ..
            }))
        ));
    }

    #[test]
    fn setup_requires_a_command_even_with_redirected_stdin() {
        let error = parse(&["--setup", "-"], false).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::MissingSubcommand);
    }

    #[test]
    fn rejects_sql_options_with_legacy_arguments() {
        for args in [
            &["-c", "SHOW WORKERS", "status"][..],
            &["-f", "setup.sql", "--setup", "setup.yaml"],
            &["--output", "text", "dump"],
            &["--bail", "reset"],
            &[
                "--coordinator",
                "http://coordinator:7373",
                "-s",
                "-",
                "start",
            ],
        ] {
            let error = parse(args, false).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{args:?}");
        }
    }
}
