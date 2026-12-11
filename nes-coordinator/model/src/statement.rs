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

use crate::Execute;
use crate::database::Database;
use crate::input_formatter::{GetInputFormatter, InputFormatterOption};
use crate::ml_model::{self, CreateMlModel, DropMlModel, GetMlModel};
use crate::query::query_fragment;
use crate::query::{self, CreateQuery, DropQuery, GetQuery, QueryWithFragments, StopQuery};
use crate::sink::{self, CreateSink, DropSink, GetSink};
use crate::source::logical::{self, CreateLogicalSource, DropLogicalSource, GetLogicalSource};
use crate::source::physical::{self, CreatePhysicalSource, DropPhysicalSource, GetPhysicalSource};
use crate::worker::{
    self, CreateWorker, DropWorker, GetWorker, GetWorkerStatus, GetWorkerVersion, WorkerVersion,
};
use anyhow::Result;
use sea_orm::ConnectionTrait;
use std::time::Duration;

#[derive(Debug)]
pub enum Statement {
    Sql(String),
    Parsed(ParsedStatement),
    /// A query read that holds its reply back as the [`Wait`] describes and returns [`StatementResult::Watched`].
    Watch(GetQuery, Wait),
}

/// A CRUD operation from a client to the coordinator.
/// Running a variant yields the matching `StatementResult` variant.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(tag = "tag")]
pub enum ParsedStatement {
    CreateWorker(CreateWorker),
    GetWorker(GetWorker),
    WorkerStatus(GetWorkerStatus),
    /// NOTE: Running it against the catalog returns an error, because the catalog does not store the versions of the workers.
    GetWorkerVersion(GetWorkerVersion),
    DropWorker(DropWorker),
    CreateQuery(CreateQuery),
    /// Already holds its text, so running it does not touch the catalog.
    ExplainQuery {
        explanation: String,
    },
    GetQuery(GetQuery),
    StopQuery(StopQuery),
    DropQuery(DropQuery),
    CreateLogicalSource(CreateLogicalSource),
    GetLogicalSource(GetLogicalSource),
    DropLogicalSource(DropLogicalSource),
    CreatePhysicalSource(CreatePhysicalSource),
    GetPhysicalSource(GetPhysicalSource),
    DropPhysicalSource(DropPhysicalSource),
    CreateSink(CreateSink),
    GetSink(GetSink),
    DropSink(DropSink),
    CreateMlModel(CreateMlModel),
    GetMlModel(GetMlModel),
    DropMlModel(DropMlModel),
    /// Already holds the options, so running it does not touch the catalog.
    GetInputFormatter(GetInputFormatter),
}

#[derive(Clone, Debug, serde::Serialize)]
pub enum StatementResult {
    CreatedLogicalSource(logical::Model),
    CreatedPhysicalSource(physical::Model),
    CreatedSink(sink::Model),
    CreatedQuery(QueryWithFragments),
    CreatedWorker(worker::Model),
    DroppedLogicalSources(Vec<logical::Model>),
    DroppedPhysicalSources(Vec<physical::Model>),
    DroppedSinks(Vec<sink::Model>),
    StoppedQueries(Vec<query::Model>),
    DroppedQueries(Vec<query::Model>),
    DroppedWorker(Option<worker::Model>),
    LogicalSource(Vec<logical::Model>),
    PhysicalSources(Vec<physical::Model>),
    Sinks(Vec<sink::Model>),
    ExplainedQuery(String),
    Queries(Vec<QueryWithFragments>),
    Watched(Watched),
    Workers(Vec<worker::Model>),
    WorkerStatus(worker::Model, Vec<query_fragment::Model>),
    WorkerVersions(Vec<WorkerVersion>),
    CreatedMlModel(ml_model::Model),
    DroppedMlModels(Vec<ml_model::Model>),
    MlModels(Vec<ml_model::Model>),
    InputFormatters(Vec<InputFormatterOption>),
}

/// The coordinator holds the reply of a watch back until the condition holds or the timeout passes.
#[derive(Debug, Clone, Copy)]
pub struct Wait {
    pub until: Until,
    pub timeout: Option<Duration>,
}

/// The condition on the selected queries that releases the reply of a watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Until {
    /// Every query is running or has terminated.
    Running,
    Terminated,
    /// Every fragment's status was observed after the request,
    /// or cannot be updated (the fragment has terminated or its host is not active).
    /// The status can change again after the reply.
    Fresh,
}

/// A terminated query satisfies every condition, so the caller checks the states of the rows.
/// A dropped query that was deleted has no row.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Watched {
    pub rows: Vec<QueryWithFragments>,
    /// The timeout passed before the condition held, and the rows are as last read.
    pub expired: bool,
}

impl ParsedStatement {
    /// Runs the statement and its triggers in one transaction.
    /// A statement can write several rows, such as a query with its fragments and links, and take operator slots on the workers.
    /// A failure part way through leaves none of these rows behind, and no concurrent statement changes the same slots in between.
    pub async fn execute_with(self, db: &Database) -> Result<StatementResult> {
        let txn = db.begin().await?;
        let response = self.execute_on(&txn).await?;
        txn.commit().await?;
        Ok(response)
    }

    /// Runs the statement on the given connection without opening a separate transaction.
    pub async fn execute_on(self, conn: &impl ConnectionTrait) -> Result<StatementResult> {
        Ok(match self {
            Self::CreateWorker(stmt) => StatementResult::CreatedWorker(stmt.execute(conn).await?),
            Self::GetWorker(stmt) => StatementResult::Workers(stmt.execute(conn).await?),
            Self::WorkerStatus(stmt) => {
                let (worker, fragments) = stmt.execute(conn).await?;
                StatementResult::WorkerStatus(worker, fragments)
            }
            Self::GetWorkerVersion(_) => {
                anyhow::bail!("the catalog cannot serve a worker version request")
            }
            Self::DropWorker(drop) => StatementResult::DroppedWorker(drop.execute(conn).await?),
            Self::CreateQuery(create) => StatementResult::CreatedQuery(create.execute(conn).await?),
            Self::ExplainQuery { explanation } => StatementResult::ExplainedQuery(explanation),
            Self::GetQuery(get) => StatementResult::Queries(get.execute(conn).await?),
            Self::StopQuery(stop) => StatementResult::StoppedQueries(stop.execute(conn).await?),
            Self::DropQuery(drop) => StatementResult::DroppedQueries(drop.execute(conn).await?),
            Self::CreateLogicalSource(create) => {
                StatementResult::CreatedLogicalSource(create.execute(conn).await?)
            }
            Self::GetLogicalSource(get) => StatementResult::LogicalSource(get.execute(conn).await?),
            Self::DropLogicalSource(drop) => {
                StatementResult::DroppedLogicalSources(drop.execute(conn).await?)
            }
            Self::CreatePhysicalSource(create) => {
                StatementResult::CreatedPhysicalSource(create.execute(conn).await?)
            }
            Self::GetPhysicalSource(get) => {
                StatementResult::PhysicalSources(get.execute(conn).await?)
            }
            Self::DropPhysicalSource(drop) => {
                StatementResult::DroppedPhysicalSources(drop.execute(conn).await?)
            }
            Self::CreateSink(create) => StatementResult::CreatedSink(create.execute(conn).await?),
            Self::GetSink(get) => StatementResult::Sinks(get.execute(conn).await?),
            Self::DropSink(drop) => StatementResult::DroppedSinks(drop.execute(conn).await?),
            Self::CreateMlModel(create) => {
                StatementResult::CreatedMlModel(create.execute(conn).await?)
            }
            Self::GetMlModel(get) => StatementResult::MlModels(get.execute(conn).await?),
            Self::DropMlModel(drop) => StatementResult::DroppedMlModels(drop.execute(conn).await?),
            Self::GetInputFormatter(get) => StatementResult::InputFormatters(get.options),
        })
    }
}
