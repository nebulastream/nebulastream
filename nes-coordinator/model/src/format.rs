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

//! Converts a statement result into one table of columns and rows, and writes it as JSON or as a fixed-width text table.

use crate::query;
use crate::source::{logical, physical};
use crate::statement::{StatementResult, Watched};
use crate::{ml_model, sink, worker};
use sea_orm::Iden;
use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};
use serde_json::Value;
use std::borrow::Cow;
use std::fmt;

const MAX_SQL_CHARS: usize = 60;

/// The result of any statement as one table, so a client reads a new statement without a new type.
/// `command` is the type of the statement, like a command tag in PostgreSQL, e.g., `SHOW WORKERS`.
/// A `SHOW` or `DROP` without a match returns the columns and no rows.
///
/// ```json
/// {"command": "SHOW WORKERS", "columns": [{"name": "name"}, ...], "rows": [{"name": "W1", ...}]}
/// ```
#[derive(Debug)]
pub struct ResultTable {
    command: &'static str,
    columns: Vec<Column>,
    rows: Vec<Vec<Cell>>,
}

/// An object and not a bare name, so that adding a field, such as the type of the column, does not break a client.
#[derive(Debug, PartialEq, Serialize)]
struct Column {
    name: String,
}

#[derive(Debug, Default, PartialEq)]
struct Cell {
    value: Value,
    /// Replaces the JSON form of the value in the text table, e.g., local time for a UTC timestamp.
    text: Option<String>,
}

impl Cell {
    fn new(value: &impl Serialize) -> Self {
        Self {
            value: serde_json::to_value(value).expect("a catalog value serializes to JSON"),
            text: None,
        }
    }

    fn text(&self) -> Cow<'_, str> {
        self.text
            .as_deref()
            .map_or_else(|| value_text(&self.value), Cow::Borrowed)
    }
}

fn value_text(value: &Value) -> Cow<'_, str> {
    match value {
        Value::String(text) => Cow::Borrowed(text),
        Value::Null => Cow::Borrowed(""),
        value => Cow::Owned(value.to_string()),
    }
}

impl ResultTable {
    fn new<I: IntoIterator<Item = impl Iden>>(command: &'static str, columns: I) -> Self {
        Self::with_headers(command, columns.into_iter().map(|c| c.to_string()))
    }

    fn with_headers<I: IntoIterator<Item = impl Into<String>>>(
        command: &'static str,
        headers: I,
    ) -> Self {
        let columns = headers.into_iter().map(|name| Column { name: name.into() });
        Self {
            command,
            columns: columns.collect(),
            rows: Vec::new(),
        }
    }

    fn row(&mut self, mut cells: Vec<Cell>) {
        // A mismatch means that a table function and its column list differ.
        // Debug builds assert, and release builds pad or cut the row so that rendering does not panic.
        debug_assert_eq!(cells.len(), self.columns.len());
        cells.resize_with(self.columns.len(), Cell::default);
        self.rows.push(cells);
    }
}

/// A row as a JSON object with its keys in column order.
/// A `serde_json::Value` object would sort the keys by name, because the workspace does not enable `preserve_order`.
struct Row<'a> {
    columns: &'a [Column],
    cells: &'a [Cell],
}

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let cells = self.columns.iter().zip(self.cells);
        serializer.collect_map(cells.map(|(column, cell)| (&column.name, &cell.value)))
    }
}

impl Serialize for ResultTable {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let rows: Vec<Row> = self
            .rows
            .iter()
            .map(|cells| Row {
                columns: &self.columns,
                cells,
            })
            .collect();
        let mut table = serializer.serialize_struct("ResultTable", 3)?;
        table.serialize_field("command", self.command)?;
        table.serialize_field("columns", &self.columns)?;
        table.serialize_field("rows", &rows)?;
        table.end()
    }
}

impl fmt::Display for ResultTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        TextTable {
            headers: self
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect(),
            rows: self
                .rows
                .iter()
                .map(|row| row.iter().map(Cell::text).collect())
                .collect(),
        }
        .fmt(f)
    }
}

/// A fixed-width table for local results and HTTP replies.
pub struct TextTable<'a> {
    headers: Vec<&'a str>,
    rows: Vec<Vec<Cow<'a, str>>>,
}

impl<'a> TextTable<'a> {
    /// Uses the supplied header order even if the JSON decoder sorted the keys.
    /// For example, headers `["name", "id"]` and row `{"id":7,"name":"W1"}` print `W1` before `7`.
    /// Missing and null values both appear as empty cells.
    pub fn from_json(
        headers: impl IntoIterator<Item = &'a str>,
        rows: &'a [serde_json::Map<String, Value>],
    ) -> Self {
        let headers: Vec<_> = headers.into_iter().collect();
        let rows = rows
            .iter()
            .map(|row| {
                headers
                    .iter()
                    .map(|&name| value_text(row.get(name).unwrap_or(&Value::Null)))
                    .collect()
            })
            .collect();
        Self { headers, rows }
    }
}

impl fmt::Display for TextTable<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Line breaks at the end of a cell would print as empty lines at the bottom of its row.
        let rows: Vec<Vec<Vec<&str>>> = self
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|text| text.trim_end().lines().collect())
                    .collect()
            })
            .collect();

        // Counting characters, not bytes, keeps multibyte UTF-8 content aligned with the borders.
        let mut widths: Vec<usize> = self
            .headers
            .iter()
            .map(|name| name.chars().count())
            .collect();
        for row in &rows {
            for (width, lines) in widths.iter_mut().zip(row) {
                for line in lines {
                    *width = (*width).max(line.chars().count());
                }
            }
        }

        let border: String = widths
            .iter()
            .map(|w| format!("+{}", "-".repeat(w + 2)))
            .collect::<String>()
            + "+";
        let line = |cells: &[&str]| -> String {
            cells
                .iter()
                .zip(&widths)
                .map(|(cell, &width)| format!(" {cell:<width$} |"))
                .collect()
        };

        writeln!(f, "{border}\n|{}\n{border}", line(&self.headers))?;
        for row in &rows {
            let height = row.iter().map(Vec::len).max().unwrap_or(0).max(1);
            for index in 0..height {
                let cells: Vec<_> = row
                    .iter()
                    .map(|lines| lines.get(index).copied().unwrap_or_default())
                    .collect();
                writeln!(f, "|{}", line(&cells))?;
            }
        }
        write!(f, "{border}")
    }
}

/// A client reads the timestamp as UTC from the JSON, and a person reads it as local time in the text table.
fn timestamp_cell(timestamp: &Option<chrono::DateTime<chrono::Utc>>) -> Cell {
    let local = timestamp.map(|ts| ts.with_timezone(&chrono::Local));
    Cell {
        text: local.map(|ts| ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string()),
        ..Cell::new(timestamp)
    }
}

/// A long query would make every line of the text table as long, and a line break in it would add a line.
/// So the text has only the start of the query, on one line, and the JSON has the whole query.
fn sql_cell(sql: &str) -> Cell {
    let mut text = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some((end, _)) = text.char_indices().nth(MAX_SQL_CHARS) {
        text.truncate(end);
        text.push('…');
    }
    Cell {
        text: Some(text),
        ..Cell::new(&sql)
    }
}

fn logical_table(command: &'static str, sources: &[logical::Model]) -> ResultTable {
    use logical::Column::*;
    let mut t = ResultTable::new(command, [Name, Schema]);
    for source in sources {
        t.row(vec![Cell::new(&source.name), Cell::new(&source.schema)]);
    }
    t
}

fn physical_table(command: &'static str, sources: &[physical::Model]) -> ResultTable {
    use physical::Column::*;
    let mut t = ResultTable::new(
        command,
        [
            Id,
            LogicalSource,
            Worker,
            SourceType,
            SourceConfig,
            ParserConfig,
            Kind,
        ],
    );
    for source in sources {
        t.row(vec![
            Cell::new(&source.id),
            Cell::new(&source.logical_source),
            Cell::new(&source.worker),
            Cell::new(&source.source_type),
            Cell::new(&source.source_config),
            Cell::new(&source.parser_config),
            Cell::new(&source.kind),
        ]);
    }
    t
}

fn sink_table(command: &'static str, sinks: &[sink::Model]) -> ResultTable {
    use sink::Column::*;
    let mut t = ResultTable::new(command, [Id, Name, Worker, SinkType, Schema, Config, Kind]);
    for sink in sinks {
        t.row(vec![
            Cell::new(&sink.id),
            Cell::new(&sink.name),
            Cell::new(&sink.worker),
            Cell::new(&sink.sink_type),
            Cell::new(&sink.schema),
            Cell::new(&sink.config),
            Cell::new(&sink.kind),
        ]);
    }
    t
}

fn query_table(command: &'static str, queries: &[query::Model]) -> ResultTable {
    use query::Column::*;
    let mut t = ResultTable::new(
        command,
        [Id, Name, State, StartTimestamp, StopTimestamp, Error, Sql],
    );
    for query in queries {
        t.row(vec![
            Cell::new(&query.id),
            Cell::new(&query.name),
            Cell::new(&query.state),
            timestamp_cell(&query.start_timestamp),
            timestamp_cell(&query.stop_timestamp),
            query.error.as_ref().map_or_else(Cell::default, |failure| {
                let (code, msg) = failure.error.code_and_message();
                Cell {
                    value: serde_json::json!({"worker": failure.worker, "code": code as u16, "msg": msg}),
                    text: Some(failure.to_string()),
                }
            }),
            sql_cell(&query.sql),
        ]);
    }
    t
}

fn worker_version_table(versions: &[worker::WorkerVersion]) -> ResultTable {
    let mut t = ResultTable::with_headers("SHOW VERSION", ["worker", "version", "error"]);
    for reported in versions {
        t.row(vec![
            Cell::new(&reported.worker),
            Cell::new(&reported.version),
            Cell::new(&reported.error),
        ]);
    }
    t
}

fn worker_table(command: &'static str, workers: &[worker::Model]) -> ResultTable {
    use worker::Column::*;
    let mut t = ResultTable::new(
        command,
        [
            Name,
            HostAddr,
            DataAddr,
            MaxOperators,
            Config,
            CurrentState,
            DesiredState,
        ],
    );
    for worker in workers {
        t.row(vec![
            Cell::new(&worker.name),
            Cell::new(&worker.host_addr),
            Cell::new(&worker.data_addr),
            Cell::new(&worker.max_operators),
            Cell::new(&worker.config),
            Cell::new(&worker.current_state),
            Cell::new(&worker.desired_state),
        ]);
    }
    t
}

fn ml_model_table(command: &'static str, models: &[ml_model::Model]) -> ResultTable {
    use ml_model::Column::*;
    let mut t = ResultTable::new(command, [Name, Path, InputSchema, OutputSchema]);
    for model in models {
        t.row(vec![
            Cell::new(&model.name),
            Cell::new(&model.path),
            Cell::new(&model.input_schema),
            Cell::new(&model.output_schema),
        ]);
    }
    t
}

impl From<&StatementResult> for ResultTable {
    fn from(result: &StatementResult) -> Self {
        use StatementResult as R;
        use std::slice::from_ref;
        match result {
            R::CreatedLogicalSource(model) => {
                logical_table("CREATE LOGICAL SOURCE", from_ref(model))
            }
            R::DroppedLogicalSources(rows) => logical_table("DROP LOGICAL SOURCE", rows),
            R::LogicalSource(rows) => logical_table("SHOW LOGICAL SOURCES", rows),
            R::CreatedPhysicalSource(model) => {
                physical_table("CREATE PHYSICAL SOURCE", from_ref(model))
            }
            R::DroppedPhysicalSources(rows) => physical_table("DROP PHYSICAL SOURCE", rows),
            R::PhysicalSources(rows) => physical_table("SHOW PHYSICAL SOURCES", rows),
            R::CreatedSink(model) => sink_table("CREATE SINK", from_ref(model)),
            R::DroppedSinks(rows) => sink_table("DROP SINK", rows),
            R::Sinks(rows) => sink_table("SHOW SINKS", rows),
            R::CreatedQuery(created) => query_table("CREATE QUERY", from_ref(&created.query)),
            R::StoppedQueries(rows) => query_table("STOP QUERY", rows),
            R::DroppedQueries(rows) => query_table("DROP QUERY", rows),
            // A watch has no SQL statement, and its rows are those of `SHOW QUERIES`.
            R::Queries(rows) | R::Watched(Watched { rows, .. }) => {
                let queries: Vec<_> = rows.iter().map(|row| row.query.clone()).collect();
                query_table("SHOW QUERIES", &queries)
            }
            R::CreatedWorker(model) => worker_table("CREATE WORKER", from_ref(model)),
            R::DroppedWorker(worker) => worker_table("DROP WORKER", worker.as_slice()),
            R::Workers(rows) => worker_table("SHOW WORKERS", rows),
            R::WorkerVersions(rows) => worker_version_table(rows),
            R::CreatedMlModel(model) => ml_model_table("CREATE MODEL", from_ref(model)),
            R::DroppedMlModels(rows) => ml_model_table("DROP MODEL", rows),
            R::MlModels(rows) => ml_model_table("SHOW MODELS", rows),
            R::ExplainedQuery(plan) => {
                let mut t = Self::with_headers("EXPLAIN", ["plan"]);
                t.row(vec![Cell::new(plan)]);
                t
            }
        }
    }
}

impl fmt::Display for StatementResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Borders and padding make a plan harder to copy and compare.
            Self::ExplainedQuery(plan) => f.write_str(plan),
            _ => fmt::Display::fmt(&ResultTable::from(self), f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Cell, Column, MAX_SQL_CHARS, ResultTable, sql_cell};
    use crate::Execute;
    use crate::database::Database;
    use crate::error::{CodedError, ErrorCode};
    use crate::ml_model::CreateMlModel;
    use crate::name::WorkerName;
    use crate::query::query_fragment::{QueryError, QueryFragmentError};
    use crate::query::{self, CreateQueryWithRefs, QueryWithFragments, setup_refs};
    use crate::sink::GetSink;
    use crate::source::logical::GetLogicalSource;
    use crate::source::physical::GetPhysicalSource;
    use crate::statement::StatementResult as R;
    use crate::worker::{self, DesiredWorkerState, GetWorker, WorkerState, WorkerVersion};
    use chrono::{Local, NaiveDateTime};
    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::{Just, Strategy, any};
    use proptest::prop_oneof;
    use serde::Serialize;
    use serde_json::{Value, json};
    use test_strategy::proptest;

    fn cell() -> impl Strategy<Value = Cell> {
        // `ä` has two bytes and `│` has three, so a width in bytes differs from a width in characters.
        // A line break gives a cell with several lines.
        let value = prop_oneof![
            Just(Value::Null),
            any::<i64>().prop_map(Value::from),
            "[a-zä│ \n]{0,12}".prop_map(Value::from),
            any::<i64>().prop_map(|threads| json!({"threads": threads})),
        ];
        (value, option::of("[a-zä│ \n]{0,12}")).prop_map(|(value, text)| Cell { value, text })
    }

    fn table() -> impl Strategy<Value = ResultTable> {
        // The string is a regular expression, and proptest generates a matching text for every column name, e.g., `query` or `a_b`.
        vec("[a-z_]{1,8}", 1..5).prop_flat_map(|names| {
            vec(vec(cell(), names.len()), 0..4).prop_map(move |rows| {
                let mut table = ResultTable::with_headers("SHOW", names.clone());
                table.rows = rows;
                table
            })
        })
    }

    /// The JSON text has `command`, `columns` and `rows`, and a row has its keys in column order.
    ///
    /// ```text
    ///   query | plan
    ///   ------+--------
    ///   "one" | "sink"
    ///   "two" | null
    ///
    ///   {"command":"SHOW","columns":[{"name":"query"},{"name":"plan"}],"rows":[{"query":"one","plan":"sink"},{"query":"two","plan":null}]}
    /// ```
    #[proptest]
    fn json_form(#[strategy(table())] table: ResultTable) {
        // A `serde_json::Value` sorts the keys of an object, so the test compares the text and not a parsed value.
        let columns = table.columns.iter();
        let columns: Vec<String> = columns
            .map(|column| format!(r#"{{"name":{}}}"#, json!(column.name)))
            .collect();
        let rows = table.rows.iter().map(|row| {
            let cells = table.columns.iter().zip(row);
            let cells: Vec<String> = cells
                .map(|(column, cell)| format!("{}:{}", json!(column.name), cell.value))
                .collect();
            format!("{{{}}}", cells.join(","))
        });
        let expected = format!(
            r#"{{"command":"SHOW","columns":[{}],"rows":[{}]}}"#,
            columns.join(","),
            rows.collect::<Vec<_>>().join(",")
        );
        assert_eq!(serde_json::to_string(&table).unwrap(), expected);
    }

    /// The text of a cell is its JSON value, without the quotes for a string and empty for null.
    /// An override replaces that text.
    ///
    /// ```text
    ///   JSON value       | override | text
    ///   -----------------+----------+----------------
    ///   "a b"            |          | a b
    ///   null             |          |
    ///   8                |          | 8
    ///   {"threads": 8}   |          | {"threads":8}
    ///   "11:00Z"         | 12:00    | 12:00
    /// ```
    #[test]
    fn cell_text() {
        assert_eq!(Cell::new(&"a b").text(), "a b");
        assert_eq!(Cell::new(&None::<i64>).text(), "");
        assert_eq!(Cell::new(&8).text(), "8");
        assert_eq!(Cell::new(&json!({"threads": 8})).text(), r#"{"threads":8}"#);
        let overridden = Cell {
            text: Some("12:00".to_string()),
            ..Cell::new(&"11:00Z")
        };
        assert_eq!(overridden.text(), "12:00");
    }

    /// All lines have the same width in characters, and every line has a `|` or a `+` below each `+` of the border.
    ///
    /// ```text
    ///   name    | plan
    ///   --------+----------------
    ///   "länge" | "sink\nsource"
    ///
    ///   +-------+--------+
    ///   | name  | plan   |
    ///   +-------+--------+
    ///   | länge | sink   |
    ///   |       | source |
    ///   +-------+--------+
    ///   ^       ^        ^
    /// ```
    #[proptest]
    fn text_is_a_grid(#[strategy(table())] table: ResultTable) {
        let text = table.to_string();
        let lines: Vec<Vec<char>> = text.lines().map(|line| line.chars().collect()).collect();
        let border = &lines[0];
        let corners: Vec<usize> = (0..border.len()).filter(|&at| border[at] == '+').collect();
        assert_eq!(corners.len(), table.columns.len() + 1);
        assert!(border.iter().all(|&c| c == '+' || c == '-'));
        for (index, line) in lines.iter().enumerate() {
            assert_eq!(line.len(), border.len());
            // The table has a border above the header, below it and after the last row.
            if [0, 2, lines.len() - 1].contains(&index) {
                assert_eq!(line, border);
            } else {
                assert!(corners.iter().all(|&at| line[at] == '|'));
            }
        }
    }

    /// A column is as wide as the longest of its name and its cell lines, in characters.
    /// `länge` has five characters in six bytes, and the name `capacity` is longer than the cell `8`.
    ///
    /// ```text
    ///   name    | capacity
    ///   --------+----------
    ///   "länge" | 8
    ///
    ///   +-------+----------+
    ///   | name  | capacity |
    ///   +-------+----------+
    ///   | länge | 8        |
    ///   +-------+----------+
    ///     5       8
    /// ```
    #[proptest]
    fn column_is_as_wide_as_its_longest_line(#[strategy(table())] table: ResultTable) {
        let text = table.to_string();
        let border = text.lines().next().unwrap();
        let dashes = border.split('+').filter(|dashes| !dashes.is_empty());
        let printed: Vec<usize> = dashes.map(|dashes| dashes.len() - 2).collect();
        for (index, column) in table.columns.iter().enumerate() {
            let texts: Vec<_> = table.rows.iter().map(|row| row[index].text()).collect();
            // The writer drops the white space at the end of a cell, so it does not count for the width.
            let lines = texts.iter().flat_map(|text| text.trim_end().lines());
            let lines = lines.chain([column.name.as_str()]);
            let longest = lines.map(|line| line.chars().count()).max();
            assert_eq!(Some(printed[index]), longest);
        }
    }

    /// Returns the cells of every line between the borders, without their padding.
    /// It cuts a line below each `+` of the border and not at `|`, because a cell can contain `|`.
    fn printed_cells(text: &str) -> Vec<Vec<String>> {
        let lines: Vec<Vec<char>> = text.lines().map(|line| line.chars().collect()).collect();
        let corners: Vec<usize> = (0..lines[0].len())
            .filter(|&at| lines[0][at] == '+')
            .collect();
        let cells = |line: &Vec<char>| -> Vec<String> {
            // A cell starts two characters after a corner of the border and ends two before the next one.
            let cells = corners.windows(2).map(|bounds| {
                let cell: String = line[bounds[0] + 2..bounds[1] - 1].iter().collect();
                cell.trim_end().to_string()
            });
            cells.collect()
        };
        let rows = lines.iter().filter(|line| line[0] == '|');
        rows.map(cells).collect()
    }

    /// A row has as many lines as its tallest cell, and a shorter cell is empty below its text.
    /// The right side shows the cells of each printed line.
    ///
    /// ```text
    ///   query | plan
    ///   ------+----------------
    ///   "one" | "sink\nsource"
    ///   "two" | null
    ///
    ///   +-------+--------+
    ///   | query | plan   |      ["query", "plan"]
    ///   +-------+--------+
    ///   | one   | sink   |      ["one",   "sink"]
    ///   |       | source |      ["",      "source"]
    ///   | two   |        |      ["two",   ""]
    ///   +-------+--------+
    /// ```
    #[proptest]
    fn text_stacks_cell_lines(#[strategy(table())] table: ResultTable) {
        let header = table.columns.iter().map(|column| column.name.clone());
        let mut expected: Vec<Vec<String>> = vec![header.collect()];
        // The text has no line between two rows, so the test cannot read a row back.
        // It builds the expected lines with the rule of the writer instead.
        for row in &table.rows {
            let texts: Vec<_> = row.iter().map(Cell::text).collect();
            let cells = texts.iter().map(|text| text.trim_end().lines().collect());
            let cells: Vec<Vec<&str>> = cells.collect();
            let height = cells.iter().map(Vec::len).max().unwrap_or(0).max(1);
            for index in 0..height {
                let line = cells
                    .iter()
                    .map(|lines| lines.get(index).map_or("", |line| line.trim_end()));
                expected.push(line.map(String::from).collect());
            }
        }
        assert_eq!(printed_cells(&table.to_string()), expected);
    }

    /// Query errors have their own JSON format, so these rows only cover queries without errors.
    fn assert_cells_are_fields<M: Serialize>(result: &R, models: &[M]) {
        let table = ResultTable::from(result);
        assert_eq!(table.rows.len(), models.len());
        for (row, model) in table.rows.iter().zip(models) {
            let model = json!(model);
            for (column, cell) in table.columns.iter().zip(row) {
                assert_eq!(Some(&cell.value), model.get(&column.name));
            }
        }
    }

    /// E.g., a worker and its row in `SHOW WORKERS`:
    ///
    /// ```text
    ///   {"name": "W1", "host_addr": "w1:8080", "data_addr": "w1:9090", "max_operators": null, "config": {}, ...}
    ///
    ///   name | host_addr | data_addr | max_operators | config | ...
    ///   -----+----------+-----------+---------------+--------+----
    ///   "W1" | "w1:8080" | "w1:9090" | null          | {}     | ...
    /// ```
    #[proptest(async = "tokio")]
    async fn cells_are_model_fields(
        mut req: CreateQueryWithRefs,
        ml_model: CreateMlModel,
        #[strategy(vec(any::<QueryWithFragments>(), 0..4))] rows: Vec<QueryWithFragments>,
    ) {
        // Only the query model has a generator, so the test creates the other models in a database from generated requests.
        let db = Database::for_test().await;
        setup_refs(&db, &mut req).await;
        let workers = GetWorker::all().execute(&db).await.unwrap();
        let logical = GetLogicalSource::all().execute(&db).await.unwrap();
        let physical = GetPhysicalSource::all().execute(&db).await.unwrap();
        let sinks = GetSink::all().execute(&db).await.unwrap();
        let ml_models = vec![ml_model.execute(&db).await.unwrap()];
        let versions: Vec<WorkerVersion> = workers
            .iter()
            .map(|worker| WorkerVersion::reported(worker.name.clone(), "1.0"))
            .collect();

        // `CREATE`, `DROP` and `SHOW` build the table of a model with the same code, so one result per model covers all three.
        assert_cells_are_fields(&R::Workers(workers.clone()), &workers);
        assert_cells_are_fields(&R::WorkerVersions(versions.clone()), &versions);
        assert_cells_are_fields(&R::LogicalSource(logical.clone()), &logical);
        assert_cells_are_fields(&R::PhysicalSources(physical.clone()), &physical);
        assert_cells_are_fields(&R::Sinks(sinks.clone()), &sinks);
        assert_cells_are_fields(&R::MlModels(ml_models.clone()), &ml_models);
        let queries: Vec<query::Model> = rows.iter().map(|row| row.query.clone()).collect();
        assert_cells_are_fields(&R::Queries(rows), &queries);
    }

    /// A `DROP WORKER` with no matching rows returns only the header.
    ///
    /// ```text
    ///   one match:   name | host_addr        | data_addr        | max_operators | ...
    ///                -----+-----------------+------------------+---------------+----
    ///                "W1" | "localhost:8080" | "localhost:9090" | null          | ...
    ///
    ///   no match:    name | host_addr        | data_addr        | max_operators | ...
    ///                -----+-----------------+------------------+---------------+----
    /// ```
    #[test]
    fn drop_worker_without_a_match_keeps_the_columns() {
        let worker = worker::Model {
            name: "W1".parse().unwrap(),
            host_addr: Some("localhost:8080".parse().unwrap()),
            data_addr: "localhost:9090".parse().unwrap(),
            max_operators: None,
            config: json!({}),
            current_state: WorkerState::Active,
            desired_state: DesiredWorkerState::Active,
        };
        let matched = ResultTable::from(&R::DroppedWorker(Some(worker)));
        let unmatched = ResultTable::from(&R::DroppedWorker(None));
        assert_eq!(unmatched.columns, matched.columns);
        assert!(unmatched.rows.is_empty());
    }

    #[proptest]
    fn query_error(mut query: query::Model, worker: WorkerName, msg: String, internal: bool) {
        let (failure, code) = if internal {
            (
                QueryFragmentError::Internal(CodedError::new(ErrorCode::CannotOpenSource, &msg)),
                4002,
            )
        } else {
            (QueryFragmentError::Transport { msg: msg.clone() }, 2304)
        };
        let error = QueryError {
            worker,
            error: failure,
        };
        query.error = Some(error.clone());
        let table = ResultTable::from(&R::StoppedQueries(vec![query]));
        let [.., cell, _] = table.rows[0].as_slice() else {
            panic!("a query row ends with the error and the SQL");
        };
        assert_eq!(
            cell.value,
            json!({"worker": error.worker, "code": code, "msg": msg})
        );
        assert_eq!(cell.text(), error.to_string());
    }

    /// The text table prints a timestamp in the local time zone, here UTC+1, and nothing for a missing one.
    ///
    /// ```text
    ///   start_timestamp        | text
    ///   -----------------------+-------------------------
    ///   "2026-12-08T09:00:00Z" | 2026-12-08 10:00:00.000
    ///   null                   |
    /// ```
    #[proptest]
    fn timestamp_text_is_local_time(query: query::Model) {
        let table = ResultTable::from(&R::StoppedQueries(vec![query.clone()]));
        let [.., start, stop, _, _] = table.rows[0].as_slice() else {
            panic!("a query row ends with the two timestamps, the error and the SQL");
        };
        for (cell, timestamp) in [(start, query.start_timestamp), (stop, query.stop_timestamp)] {
            // The generator creates timestamps in whole seconds, so the text with milliseconds parses back to the same time.
            let text = cell.text.as_deref();
            let printed = text
                .map(|text| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.3f").unwrap());
            let local = timestamp.map(|ts| ts.with_timezone(&Local).naive_local());
            assert_eq!(printed, local);
        }
    }

    /// The text table prints a query on one line and cuts it after 60 characters.
    ///
    /// ```text
    ///   sql                  | text
    ///   ---------------------+-----------------
    ///   "SELECT a\n  FROM b" | SELECT a FROM b
    /// ```
    #[test]
    fn sql_text_is_short() {
        assert_eq!(sql_cell("SELECT a\n  FROM b").text(), "SELECT a FROM b");
        // `ä` has two bytes, so a limit in bytes would cut the text earlier.
        let longest = "ä".repeat(MAX_SQL_CHARS);
        assert_eq!(sql_cell(&longest).text(), longest);
        assert_eq!(
            sql_cell(&format!("{longest}ä")).text(),
            format!("{longest}…")
        );
    }

    /// `EXPLAIN` returns the column `plan` and one row, with the whole plan in one cell.
    ///
    /// ```text
    ///   plan
    ///   ----------------
    ///   "SINK\nSOURCE"
    /// ```
    #[proptest]
    fn explain_is_one_cell(plan: String) {
        let table = ResultTable::from(&R::ExplainedQuery(plan.clone()));
        let column = Column {
            name: "plan".to_string(),
        };
        assert_eq!(table.command, "EXPLAIN");
        assert_eq!(table.columns, [column]);
        assert_eq!(table.rows, [[Cell::new(&plan)]]);
    }
}
