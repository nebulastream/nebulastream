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

/// Yields trimmed SQL statements in order.
/// Skips statements that contain only whitespace or complete comments.
pub(crate) struct StatementSplitter<'a> {
    remaining: &'a str,
}

impl<'a> StatementSplitter<'a> {
    pub(crate) fn new(input: &'a str) -> Self {
        Self { remaining: input }
    }
}

impl<'a> Iterator for StatementSplitter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.remaining.is_empty() {
            let (statement, rest) = split_first(self.remaining);
            self.remaining = rest;
            let statement = statement.trim();
            if !statement.is_empty() {
                return Some(statement);
            }
        }
        None
    }
}

/// Splits the input at the first semicolon outside quotes and comments.
/// Whitespace and complete comments alone yield an empty first slice.
/// The second is empty if there is no more input.
///
/// ```text
/// SELECT 'a;b'; SHOW WORKERS;
/// ^^^^^^^^^^^^ ^^^^^^^^^^^^^^
/// statement    remaining input (including the leading space)
/// ```
fn split_first(input: &str) -> (&str, &str) {
    // The rules for quotes and comments follow nes-sql-parser/AntlrSQL.g4.
    // Parsing the entire script at once would prevent earlier statements from running
    // if a later statement contains a syntax error.
    enum State {
        Normal,
        String,
        QuotedIdentifier,
        LineComment,
        BlockComment(usize),
    }

    // Keep leading comments with the SQL that follows them, e.g. `/* source */ SHOW LOGICAL SOURCES`.
    let mut has_sql = false;
    let mut state = State::Normal;
    let mut end = input.len();
    let mut chars = input.char_indices();
    while let Some((index, ch)) = chars.next() {
        let rest = chars.as_str();
        match (&mut state, ch) {
            (State::Normal, ';') => {
                end = index;
                break;
            }
            (State::Normal, '-') if rest.starts_with('-') => {
                chars.next();
                state = State::LineComment;
            }
            (State::Normal, '/') if rest.starts_with('*') => {
                chars.next();
                state = State::BlockComment(1);
            }
            (State::Normal, _) => {
                has_sql |= !ch.is_whitespace();
                state = match ch {
                    '\'' => State::String,
                    '"' => State::QuotedIdentifier,
                    _ => State::Normal,
                };
            }
            (State::String, '\\') => {
                chars.next();
            }
            (State::String, '\'') | (State::QuotedIdentifier, '"') => state = State::Normal,
            (State::LineComment, '\\') if rest.starts_with('\n') => {
                chars.next();
            }
            (State::LineComment, '\r' | '\n') => state = State::Normal,
            (State::BlockComment(depth), '/') if rest.starts_with('*') => {
                chars.next();
                *depth += 1;
            }
            (State::BlockComment(depth), '*') if rest.starts_with('/') => {
                chars.next();
                *depth -= 1;
                if *depth == 0 {
                    state = State::Normal;
                }
            }
            _ => {}
        }
    }
    // Let the coordinator report an unterminated block comment, even if it is the entire input.
    let statement = if has_sql || matches!(state, State::BlockComment(_)) {
        &input[..end]
    } else {
        ""
    };

    // The iterator has already consumed the separator at `end`, if there was one.
    (statement, chars.as_str())
}

#[cfg(test)]
mod tests {
    use super::{StatementSplitter, split_first};
    use proptest::prelude::*;

    fn split(input: &str) -> Vec<&str> {
        StatementSplitter::new(input).collect()
    }

    #[test]
    fn skips_empty_statements() {
        for input in ["", " \t\r\n", ";;;"] {
            assert!(split(input).is_empty(), "{input:?}");
        }
        let input = " ;\n; SHOW WORKERS ;;\t; INVALID SQL  ";
        assert_eq!(split(input), ["SHOW WORKERS", "INVALID SQL"]);
    }

    #[test]
    fn preserves_quoted_semicolons() {
        let input = r#"SELECT 'it\'s;here'; SELECT "a;b";"#;
        assert_eq!(split(input), [r"SELECT 'it\'s;here'", r#"SELECT "a;b""#]);
    }

    #[test]
    fn ignores_delimiters_inside_other_lexical_contexts() {
        for statement in [
            "SELECT '/* comment */;'",
            "SELECT '-- comment;'",
            r#"SELECT "a'b;c""#,
            r#"SELECT "/* comment */;""#,
            "/* 'unclosed */ SHOW WORKERS",
            "-- 'unclosed\nSHOW WORKERS",
            "SHOW /* -- ; */ WORKERS",
        ] {
            let input = format!("{statement}; SHOW QUERIES;");
            assert_eq!(split(&input), [statement, "SHOW QUERIES"]);
        }
    }

    #[test]
    fn handles_escaped_backslashes() {
        let input = r"SELECT 'a\\'; SHOW WORKERS;";
        assert_eq!(split(input), [r"SELECT 'a\\'", "SHOW WORKERS"]);
    }

    #[test]
    fn handles_line_endings() {
        for newline in ["\n", "\r", "\r\n"] {
            let statement = format!("-- comment;{newline}SHOW WORKERS");
            let input = format!("{statement}; SHOW QUERIES");
            assert_eq!(split(&input), [statement.as_str(), "SHOW QUERIES"]);
        }
    }

    #[test]
    fn skips_comment_only_statements() {
        let input = "/* ; */; -- ;\n; SHOW WORKERS; -- trailing";
        assert_eq!(split(input), ["SHOW WORKERS"]);
    }

    #[test]
    fn preserves_comments_within_statements() {
        let line = "SHOW -- comment\\\ncontinued ;\nWORKERS";
        let block = "SHOW /* outer /* inner */ ; */ QUERIES";
        let input = format!("{line}; {block};");
        assert_eq!(split(&input), [line, block]);
    }

    #[test]
    fn preserves_unterminated_constructs() {
        for input in [
            "/* unfinished;",
            "SELECT 'unfinished;",
            "SELECT \"unfinished;",
            "SELECT 'trailing\\",
            "/* outer /* inner */",
        ] {
            assert_eq!(split(input), [input]);
        }
    }

    fn statement_sequence() -> impl Strategy<Value = Vec<String>> {
        // Both limits are arbitrary and keep failing scripts small enough to shrink quickly.
        const MAX_PARTS_PER_STATEMENT: usize = 8;
        const MAX_STATEMENTS_PER_SCRIPT: usize = 8;

        let sql_part = prop::sample::select(vec![
            "value",
            "温度",
            "'a;b'",
            r"'it\'s;here'",
            r"'a\\'",
            r#""a;b""#,
            "'/* comment */'",
            "'-- comment'",
            "/* comment; */",
            "/* outer /* inner; */ */",
            "-- comment;\n",
            "-- continued\\\ncomment;\n",
        ]);
        let statement = prop::collection::vec(sql_part, 0..=MAX_PARTS_PER_STATEMENT)
            .prop_map(|parts| format!("SELECT {} FROM src into sink", parts.join(" ")));
        prop::collection::vec(statement, 0..=MAX_STATEMENTS_PER_SCRIPT)
    }

    proptest! {
        #[test]
        fn preserves_statements(
            statements in statement_sequence(),
            trailing_semicolon in any::<bool>(),
        ) {
            let mut input = statements.join(";");
            if trailing_semicolon {
                input.push(';');
            }

            prop_assert_eq!(split(&input), statements);
        }

        #[test]
        fn always_makes_progress(input in any::<String>()) {
            let mut remaining = input.as_str();
            while !remaining.is_empty() {
                let (_, rest) = split_first(remaining);
                prop_assert!(rest.len() < remaining.len());
                remaining = rest;
            }
        }
    }
}
