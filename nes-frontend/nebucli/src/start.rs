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
use crate::DEFAULT_REQUEST_TIMEOUT;
use anyhow::{Context, Result, bail};
use coordinator_bridge::coded;
use futures::future::join_all;
use model::identifier::QueryId;
use model::name::Identifier;
use model::query::{DropQuery, GetQuery};
use model::sink::CreateSink;
use model::source::logical::CreateLogicalSource;
use model::source::physical::CreatePhysicalSource;
use model::statement::{ParsedStatement, Statement, StatementResult};
use model::worker::CreateWorker;
use model::worker::endpoint::NetworkAddr;
use request_handler::Client;
use serde::Deserialize;
use std::collections::HashSet;
use std::io::Read;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Setup {
    #[serde(default)]
    query: Query,
    #[serde(default)]
    sinks: Vec<Sink>,
    #[serde(default, alias = "logical")]
    logical_sources: Vec<LogicalSource>,
    #[serde(default, alias = "physical")]
    physical_sources: Vec<PhysicalSource>,
    #[serde(default)]
    models: Vec<Model>,
    workers: Vec<Worker>,
    #[serde(default)]
    pub(crate) optimizer: serde_yaml::Value,
}

/// The data type of a schema field.
/// The catalog stores a type as its numeric discriminant, so the variants must keep the order of the C++ enum `DataType::Type`.
#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
enum DataTypeKind {
    Uint8,
    Uint16,
    Uint32,
    Uint64,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Boolean,
    Char,
    Undefined,
    Varsized,
}

impl DataTypeKind {
    const fn sql_name(self) -> &'static str {
        match self {
            Self::Uint8 => "UINT8",
            Self::Uint16 => "UINT16",
            Self::Uint32 => "UINT32",
            Self::Uint64 => "UINT64",
            Self::Int8 => "INT8",
            Self::Int16 => "INT16",
            Self::Int32 => "INT32",
            Self::Int64 => "INT64",
            Self::Float32 => "FLOAT32",
            Self::Float64 => "FLOAT64",
            Self::Boolean => "BOOLEAN",
            Self::Char => "CHAR",
            Self::Undefined => "UNDEFINED",
            Self::Varsized => "VARSIZED",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaField {
    name: String,
    #[serde(rename = "type")]
    data_type: DataTypeKind,
    #[serde(default)]
    nullable: bool,
}

/// Converts the fields to the schema JSON format of the catalog and the C++ planner.
/// For example, a UINT64 field that is not nullable:
///     [{"name": "ID", "dataType": [3, false]}]
fn convert_schema(fields: Vec<SchemaField>) -> Result<serde_json::Value> {
    let fields = fields
        .into_iter()
        .map(|f| {
            Ok(serde_json::json!({"name": Identifier::parse(&f.name)?, "dataType": [f.data_type as u8, f.nullable]}))
        })
        .collect::<Result<_>>()?;
    Ok(serde_json::Value::Array(fields))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogicalSource {
    name: String,
    schema: Vec<SchemaField>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PhysicalSource {
    #[serde(alias = "logical")]
    logical_source: String,
    #[serde(alias = "host")]
    host_addr: NetworkAddr,
    #[serde(alias = "type")]
    source_type: String,
    #[serde(default)]
    source_config: serde_yaml::Value,
    #[serde(default)]
    parser_config: serde_yaml::Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sink {
    name: String,
    #[serde(alias = "host")]
    host_addr: NetworkAddr,
    #[serde(alias = "type")]
    sink_type: String,
    schema: Vec<SchemaField>,
    #[serde(default)]
    config: serde_yaml::Value,
    #[serde(default)]
    parser_config: serde_yaml::Value,
}

/// An ML model definition.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Model {
    name: String,
    path: String,
    input: Vec<SchemaField>,
    output: Vec<SchemaField>,
}

/// Replaces a pair of surrounding backticks with double quotes.
/// A setup file may quote a name with backticks, and SQL and the catalog accept only double quotes.
fn sql_identifier(name: &str) -> String {
    if name.len() > 2 && name.starts_with('`') && name.ends_with('`') {
        format!("\"{}\"", &name[1..name.len() - 1])
    } else {
        name.to_string()
    }
}

impl Model {
    /// Returns the model as a CREATE MODEL statement.
    /// nebucli sends a model as SQL, because the planner loads and validates the model file when it plans the statement.
    fn into_sql(self) -> String {
        let fields = |fields: &[SchemaField]| {
            fields
                .iter()
                .map(|f| format!("{} {}", sql_identifier(&f.name), f.data_type.sql_name()))
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "CREATE MODEL IF NOT EXISTS {} ('{}') INPUT ({}) OUTPUT ({})",
            sql_identifier(&self.name),
            self.path.replace('\'', "''"),
            fields(&self.input),
            fields(&self.output),
        )
    }
}

#[derive(Deserialize, Default)]
#[serde(untagged)]
enum Query {
    #[default]
    None,
    Single(QueryEntry),
    Multiple(Vec<QueryEntry>),
}

/// A query of the setup file: either the bare SQL, or a mapping that can also name or disable the query.
///     query:
///       - SELECT * FROM a INTO b
///       - name: filtered
///         query: SELECT * FROM a WHERE x > 1 INTO c
///       - name: unused
///         query: SELECT * FROM a INTO d
///         disabled: true
#[derive(Deserialize)]
#[serde(untagged)]
enum QueryEntry {
    Sql(String),
    Named(NamedQueryEntry),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedQueryEntry {
    #[serde(default)]
    name: Option<String>,
    query: String,
    /// `start`, `stop` and `status` skip a disabled query, so a setup file can keep a query without running it.
    #[serde(default)]
    disabled: bool,
}

/// A query to submit, with the name that `stop` and `status` select it by.
pub struct SetupQuery {
    pub name: Option<Identifier>,
    pub sql: String,
}

impl SetupQuery {
    pub const fn unnamed(sql: String) -> Self {
        Self { name: None, sql }
    }

    /// The statement that creates the query. A named query becomes `CREATE QUERY <name> AS <sql>`.
    fn create_statement(&self) -> String {
        match &self.name {
            Some(name) => format!("CREATE QUERY {} AS {}", name.to_sql(), self.sql),
            None => self.sql.clone(),
        }
    }
}

impl Query {
    /// Returns the queries that are not disabled.
    /// Fails on an invalid name, on a name that two queries of the file hold,
    /// and when only some queries of the file have a name, because `stop` and `status` select only the named ones.
    fn enabled(&self) -> Result<Vec<SetupQuery>> {
        let entries: Vec<&QueryEntry> = match self {
            Self::None => vec![],
            Self::Single(entry) => vec![entry],
            Self::Multiple(entries) => entries.iter().collect(),
        };
        let named = entries
            .iter()
            .filter(|entry| {
                matches!(
                    entry,
                    QueryEntry::Named(NamedQueryEntry { name: Some(_), .. })
                )
            })
            .count();
        if named != 0 && named != entries.len() {
            bail!(
                "{} of the {} queries in the setup file have no name: name all queries or none",
                entries.len() - named,
                entries.len()
            );
        }
        let mut names = HashSet::new();
        let mut queries = Vec::new();
        for entry in entries {
            let (name, sql) = match entry {
                QueryEntry::Sql(sql) => (None, sql),
                QueryEntry::Named(named) if named.disabled => continue,
                QueryEntry::Named(named) => (named.name.as_deref(), &named.query),
            };
            let name = name
                .map(|name| {
                    Identifier::parse(&sql_identifier(name))
                        .with_context(|| format!("invalid query name '{name}'"))
                })
                .transpose()?;
            if let Some(name) = &name
                && !names.insert(name.clone())
            {
                bail!("duplicate query name '{name}' in the setup file");
            }
            queries.push(SetupQuery {
                name,
                sql: sql.clone(),
            });
        }
        Ok(queries)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Worker {
    #[serde(alias = "host")]
    host_addr: NetworkAddr,
    #[serde(alias = "data_address")]
    data_addr: NetworkAddr,
    #[serde(default)]
    max_operators: Option<i32>,
    #[serde(default, alias = "downstream")]
    peers: Vec<NetworkAddr>,
    #[serde(default)]
    config: serde_yaml::Value,
}

/// Flattens nested YAML into one JSON object with dot-separated keys and string values:
///     {worker: {network: {receiver_queue_size: 2}}} -> {"worker.network.receiver_queue_size": "2"}
/// Every key starts with `prefix`, unless the prefix is empty.
/// Options missing from the setup file give an empty object.
/// Fails on a value that is neither a mapping, a string, a number nor a boolean.
pub(crate) fn flatten_cfg(value: &serde_yaml::Value, prefix: &str) -> Result<serde_json::Value> {
    let mut map = serde_json::Map::new();
    match value {
        serde_yaml::Value::Null => {}
        serde_yaml::Value::Mapping(_) => flatten_recursive(value, prefix, &mut map)?,
        _ => bail!("expected a mapping of options"),
    }
    Ok(serde_json::Value::Object(map))
}

fn flatten_recursive(
    value: &serde_yaml::Value,
    prefix: &str,
    out: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    let scalar = match value {
        serde_yaml::Value::Mapping(m) => {
            for (k, v) in m {
                let Some(key) = k.as_str() else {
                    bail!("an option name under '{prefix}' is not a string");
                };
                let key = sql_identifier(key);
                let full = if prefix.is_empty() {
                    key
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_recursive(v, &full, out)?;
            }
            return Ok(());
        }
        serde_yaml::Value::String(s) => s.clone(),
        serde_yaml::Value::Number(n) => n.to_string(),
        serde_yaml::Value::Bool(b) => b.to_string(),
        _ => bail!("option '{prefix}' must be a mapping, a string, a number or a boolean"),
    };
    out.insert(prefix.to_string(), serde_json::Value::String(scalar));
    Ok(())
}

impl Setup {
    /// The statements that create everything in the setup file, and the queries of the file.
    /// Workers and logical sources come first, because the catalog rejects a statement that refers to a missing entry:
    /// a physical source refers to a worker and a logical source, and a sink refers to a worker.
    fn into_statements(self, embedded: bool) -> Result<(Vec<Statement>, Vec<SetupQuery>)> {
        let queries = self.query.enabled()?;
        let mut stmts = Vec::new();

        // The catalog would accept a duplicate host of the setup file, because the worker statements set `if_not_exists`.
        let mut hosts = HashSet::new();
        for worker in &self.workers {
            if !hosts.insert(&worker.host_addr) {
                bail!("duplicate worker host '{}'", worker.host_addr);
            }
        }

        for worker in self.workers {
            // A remote worker takes its options when it starts, and the coordinator rejects a statement that sets them.
            // The setup file can still hold them for the tool that starts the workers.
            let config = if embedded {
                flatten_cfg(&worker.config, "")
                    .with_context(|| format!("worker {}", worker.host_addr))?
            } else {
                serde_json::Value::Null
            };
            stmts.push(ParsedStatement::CreateWorker(CreateWorker {
                host_addr: worker.host_addr,
                data_addr: worker.data_addr,
                max_operators: worker.max_operators,
                peers: worker.peers,
                config,
                if_not_exists: true,
            }));
        }

        for logical_source in self.logical_sources {
            stmts.push(ParsedStatement::CreateLogicalSource(CreateLogicalSource {
                name: Identifier::parse(&logical_source.name)?,
                schema: convert_schema(logical_source.schema)?.try_into()?,
                if_not_exists: true,
            }));
        }

        for physical_source in self.physical_sources {
            let source_type = sql_identifier(&physical_source.source_type);
            let context = || format!("physical source for {}", physical_source.logical_source);
            let source_config =
                flatten_cfg(&physical_source.source_config, "").with_context(context)?;
            let parser_config =
                flatten_cfg(&physical_source.parser_config, "").with_context(context)?;
            let resolved = coordinator_bridge::resolve_setup_source(
                &source_type,
                &physical_source.host_addr.to_string(),
                &source_config.to_string(),
                &parser_config.to_string(),
            )
            .map_err(coded)
            .with_context(context)?;
            stmts.push(ParsedStatement::CreatePhysicalSource(
                CreatePhysicalSource {
                    logical_source: Identifier::parse(&physical_source.logical_source)?,
                    host_addr: physical_source.host_addr,
                    source_type: Identifier::parse(&source_type)?,
                    source_config: serde_json::from_str(&resolved.source_config)?,
                    parser_config: serde_json::from_str(&resolved.parser_config)?,
                    if_not_exists: true,
                },
            ));
        }

        for sink in self.sinks {
            let name = Identifier::parse(&sink.name)?;
            // The SQL binder rejects a sink name of only digits, because the numeric id identifies a sink without a name.
            // A typed statement does not pass the binder, so nebucli repeats the check.
            if name.canonical().chars().all(|c| c.is_ascii_digit()) {
                bail!("sink name '{name}' is invalid: only-digit names are reserved");
            }
            let sink_type = sql_identifier(&sink.sink_type);
            let context = || format!("sink {name}");
            let sink_config = flatten_cfg(&sink.config, "").with_context(context)?;
            let parser_config = flatten_cfg(&sink.parser_config, "").with_context(context)?;
            let config = coordinator_bridge::resolve_setup_sink(
                &sink_type,
                &sink.host_addr.to_string(),
                &sink_config.to_string(),
                &parser_config.to_string(),
            )
            .map_err(coded)
            .with_context(context)?;
            stmts.push(ParsedStatement::CreateSink(CreateSink {
                name,
                host_addr: sink.host_addr,
                sink_type: Identifier::parse(&sink_type)?,
                schema: convert_schema(sink.schema)?.try_into()?,
                config: serde_json::from_str(&config)?,
                if_not_exists: true,
            }));
        }

        let mut stmts: Vec<Statement> = stmts.into_iter().map(Statement::Parsed).collect();
        for model in self.models {
            stmts.push(Statement::Sql(model.into_sql()));
        }

        Ok((stmts, queries))
    }
}

/// Reads the setup file from the `-s` path, `$NES_SETUP_FILE`, `setup.yaml` or `setup.yml`, in that order.
/// Returns `None` when no path is given and no default file exists.
fn read_setup_yaml(path: Option<&str>) -> Result<Option<String>> {
    let yaml = if let Some(path) = path {
        if path == "-" {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            buf
        } else {
            std::fs::read_to_string(path)
                .with_context(|| format!("cannot read setup file: {path}"))?
        }
    } else if let Ok(path) = std::env::var("NES_SETUP_FILE") {
        std::fs::read_to_string(&path)
            .with_context(|| format!("cannot read setup file from NES_SETUP_FILE: {path}"))?
    } else if std::path::Path::new("setup.yaml").exists() {
        std::fs::read_to_string("setup.yaml")?
    } else if std::path::Path::new("setup.yml").exists() {
        std::fs::read_to_string("setup.yml")?
    } else {
        return Ok(None);
    };
    Ok(Some(yaml))
}

pub fn load_setup_file(path: Option<&str>) -> Result<Setup> {
    let Some(yaml) = read_setup_yaml(path)? else {
        bail!("no setup file found (tried -s flag, $NES_SETUP_FILE, setup.yaml, setup.yml)");
    };
    serde_yaml::from_str(&yaml).context("failed to parse setup file")
}

/// Returns the names of the enabled named queries of the setup file, for `stop` and `status` without query arguments.
/// Returns `None` when no path is given and no default setup file exists.
pub fn setup_query_names(path: Option<&str>) -> Result<Option<Vec<Identifier>>> {
    let Some(yaml) = read_setup_yaml(path)? else {
        return Ok(None);
    };
    let setup: Setup = serde_yaml::from_str(&yaml).context("failed to parse setup file")?;
    Ok(Some(
        setup
            .query
            .enabled()?
            .into_iter()
            .filter_map(|query| query.name)
            .collect(),
    ))
}

/// Sends the setup statements and returns the queries of the setup file.
/// Every `start` and `dump` sends the whole setup to a catalog that persists between invocations,
/// so every statement creates only what does not exist yet.
/// The catalog keeps an existing entry even when the setup file defines it differently,
/// and nebucli prints a warning for each detected difference.
pub async fn send_setup(client: &Client, setup: Setup, embedded: bool) -> Result<Vec<SetupQuery>> {
    let (statements, queries) = setup.into_statements(embedded)?;
    for stmt in statements {
        let requested = if let Statement::Parsed(parsed) = &stmt {
            Some(parsed.clone())
        } else {
            None
        };
        let result = client.send(stmt).await?;
        if let Some(entry) = requested.and_then(|requested| changed_entry(&requested, &result)) {
            eprintln!(
                "Warning: {entry} differs from the setup file, the existing definition is kept"
            );
        }
    }
    Ok(queries)
}

/// Returns the kept catalog entry when the setup file defines it differently, for example `sink MYSINK`.
fn changed_entry(requested: &ParsedStatement, existing: &StatementResult) -> Option<String> {
    use serde_json::Value;
    match (requested, existing) {
        (ParsedStatement::CreateWorker(worker), StatementResult::CreatedWorker(row)) => {
            // The worker row does not hold the peers, so this comparison misses a changed peer list.
            (row.data_addr != worker.data_addr
                || row.max_operators != worker.max_operators
                || row.config != worker.config)
                .then(|| format!("worker {}", worker.host_addr))
        }
        (
            ParsedStatement::CreateLogicalSource(source),
            StatementResult::CreatedLogicalSource(row),
        ) => (row.schema != Value::from(source.schema.clone()))
            .then(|| format!("logical source {}", source.name)),
        (ParsedStatement::CreateSink(sink), StatementResult::CreatedSink(row)) => (row.host_addr
            != sink.host_addr
            || row.sink_type != sink.sink_type
            || row.schema != Value::from(sink.schema.clone())
            || row.config != Value::from(sink.config.clone()))
        .then(|| format!("sink {}", sink.name)),
        // NOTE: The catalog matches a physical source on its full definition,
        // so it creates a changed physical source in addition to the existing one, and there is no difference to report.
        // nebucli sends a model as SQL, so it has no typed statement to compare.
        _ => None,
    }
}

/// Frees the names of the queries to start.
/// The catalog keeps a terminated query and its name until a drop, so a named query could start only once.
/// Fails before it drops anything when an active query holds one of the names, so `start` never restarts a query.
/// Otherwise it drops the terminated queries that hold the names, and prints their final state, because the drop deletes them.
async fn replace_ended_queries(client: &Client, queries: &[SetupQuery]) -> Result<()> {
    let mut ended = Vec::new();
    let mut active = Vec::new();
    for name in queries.iter().filter_map(|query| query.name.as_ref()) {
        let read = GetQuery {
            name: Some(name.clone()),
            ..GetQuery::all()
        };
        let StatementResult::Queries(rows) = client
            .send(Statement::Parsed(ParsedStatement::GetQuery(read)))
            .await?
        else {
            bail!("reading the query named {name} returned no queries");
        };
        // A dropped query that has not terminated yet keeps its row, but no longer holds the name.
        for query in rows
            .into_iter()
            .map(|row| row.query)
            .filter(|query| !query.dropped)
        {
            if query.state.is_terminal() {
                ended.push(query);
            } else {
                active.push(format!(
                    "{} (id {}, {})",
                    query.name, *query.id, query.state
                ));
            }
        }
    }
    if !active.is_empty() {
        bail!(
            "already active, stop these queries first: {}",
            active.join(", ")
        );
    }

    for query in ended {
        let stop = query
            .stop_timestamp
            .map(|at| format!(" at {at}"))
            .unwrap_or_default();
        let error = query
            .error
            .as_ref()
            .map(|err| format!(": {} on {}", err.error, err.host_addr))
            .unwrap_or_default();
        eprintln!(
            "Replacing query {} (id {}, {}{stop}{error})",
            query.name, *query.id, query.state
        );
        // The catalog deletes a terminated query when it is dropped, which frees its name.
        let drop = DropQuery::all().with_filters(GetQuery::all().with_id(query.id));
        client
            .send(Statement::Parsed(ParsedStatement::DropQuery(drop)))
            .await
            .with_context(|| format!("failed to drop the terminated query {}", query.name))?;
    }
    Ok(())
}

pub async fn run(
    client: &Client,
    setup: Setup,
    embedded: bool,
    cli_queries: &[String],
    until_completed: bool,
) -> Result<()> {
    let file_queries = send_setup(client, setup, embedded).await?;

    let queries: Vec<SetupQuery> = if cli_queries.is_empty() {
        file_queries
    } else {
        cli_queries
            .iter()
            .cloned()
            .map(SetupQuery::unnamed)
            .collect()
    };

    if queries.is_empty() {
        bail!("no queries provided (pass as arguments or include in setup file)");
    }

    replace_ended_queries(client, &queries).await?;

    // A query should reach Running within the request timeout.
    // A query can take arbitrarily long to complete, so that wait has no timeout.
    let timeout = if until_completed {
        None
    } else {
        Some(DEFAULT_REQUEST_TIMEOUT)
    };

    let results: Vec<Result<QueryId>> = join_all(queries.iter().map(|query| async move {
        let id = client.create(query.create_statement()).await?.query.id;
        if until_completed {
            client.await_completed(vec![id], timeout).await?;
        } else {
            client.await_running(vec![id], timeout).await?;
        }
        Ok(id)
    }))
    .await;

    // nebucli prints the ids after every query has settled,
    // so that they appear in the order of the queries and not in their start order.
    let mut errors = Vec::new();
    for result in results {
        match result {
            Ok(id) => println!("{}", *id),
            Err(error) => errors.push(error),
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        let reasons: Vec<_> = errors.iter().map(|err| format!("{err:#}")).collect();
        bail!(
            "{} query/queries failed: {}",
            errors.len(),
            reasons.join("; ")
        )
    }
}
