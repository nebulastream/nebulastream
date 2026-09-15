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

//! The catalog lookups and writes the C++ optimizer makes while planning a statement.
//! They all run on the transaction of the request that is being planned,
//! so the optimizer sees the writes of that request and a rollback undoes them.
//! The optimizer thread has no async runtime, so each call blocks on the runtime of the request.
//! Every name in these calls is in SQL form, as described in `nes-coordinator/model/src/name.rs`.

use model::Execute;
use model::error::{CodedError, ErrorCode};
use model::ml_model::GetMlModel;
use model::name::Identifier;
use model::query;
use model::sink::{CreateAnonymousSink, GetSink};
use model::source::logical::GetLogicalSource;
use model::source::physical::{CreateAnonymousSource, GetPhysicalSource};
use model::worker::network_link::Entity as NetworkLinkEntity;
use model::worker::{DesiredWorkerState, GetWorker};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter};
use std::collections::HashSet;
use std::sync::OnceLock;
use tokio::runtime::Handle;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    struct ResolvedSource {
        name: String,
        schema_json: String,
        physical_sources: Vec<SourceDescriptor>,
    }

    struct SourceDescriptor {
        id: i64,
        host_addr: String,
        source_config_json: String,
        parser_config_json: String,
    }

    struct SinkDescriptor {
        id: i64,
        name: String,
        host_addr: String,
        schema_json: String,
        config_json: String,
    }

    struct RegisteredConnector {
        id: i64,
        host_addr: String,
    }

    struct PlacementWorker {
        host_addr: String,
        data_addr: String,
        /// The operators that the worker can still host, -1 when the worker has no limit.
        free_operators: i32,
    }

    struct NetworkLink {
        src_addr: String,
        dst_addr: String,
    }

    struct PlacementTopology {
        workers: Vec<PlacementWorker>,
        links: Vec<NetworkLink>,
    }

    extern "Rust" {
        #[derive(ExternType)]
        type PlanningTransaction;

        fn resolve_source(ctx: &PlanningTransaction, name: &str) -> Result<ResolvedSource>;
        fn get_sink_descriptor(ctx: &PlanningTransaction, name: &str) -> Result<SinkDescriptor>;
        fn get_placement_topology(ctx: &PlanningTransaction) -> Result<PlacementTopology>;
        /// One JSON object with the keys `name`, `path`, `imported`, `inputs` and `outputs`.
        fn get_ml_model(ctx: &PlanningTransaction, name: &str) -> Result<String>;
        fn contains_query(ctx: &PlanningTransaction, name: &str) -> Result<bool>;
        fn create_anonymous_source(
            ctx: &PlanningTransaction,
            internal: bool,
            source_type: &str,
            source_config_json: &str,
            parser_config_json: &str,
            host_addr: &str,
        ) -> Result<RegisteredConnector>;
        fn create_anonymous_sink(
            ctx: &PlanningTransaction,
            internal: bool,
            sink_type: &str,
            schema_json: &str,
            config_json: &str,
            host_addr: &str,
        ) -> Result<RegisteredConnector>;
    }
}

/// One request's transaction and the runtime that completes its futures.
/// The optimizer borrows both for one planning call, so the request keeps ownership of the transaction.
pub struct PlanningTransaction {
    pub(crate) txn: DatabaseTransaction,
    handle: Handle,
    pub(crate) catalog_error: OnceLock<anyhow::Error>,
}

impl PlanningTransaction {
    pub(crate) fn new(txn: DatabaseTransaction, handle: Handle) -> Self {
        Self {
            txn,
            handle,
            catalog_error: OnceLock::new(),
        }
    }

    /// CXX carries the message in an exception. Keep the original error, including its
    /// code, so the Rust caller can fail the request when planning returns.
    pub(crate) fn execute<T>(
        &self,
        operation: impl AsyncFnOnce(&DatabaseTransaction) -> anyhow::Result<T>,
    ) -> Result<T, String> {
        self.handle.block_on(operation(&self.txn)).map_err(|error| {
            let message = format!("{error:#}");
            let error = if error.downcast_ref::<CodedError>().is_none()
                && error.downcast_ref::<sea_orm::DbErr>().is_some()
            {
                CodedError::new(ErrorCode::CatalogUnavailable, message.clone()).into()
            } else {
                error
            };
            let _ = self.catalog_error.set(error);
            message
        })
    }
}

pub(crate) fn resolve_source(
    ctx: &PlanningTransaction,
    name: &str,
) -> Result<ffi::ResolvedSource, String> {
    ctx.execute(async |txn| {
        let logical = GetLogicalSource::all()
            .with_name(Identifier::parse(name)?)
            .execute(txn)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| {
                CodedError::new(
                    ErrorCode::UnknownSourceName,
                    format!("logical source '{name}' not found"),
                )
            })?;
        let physical_sources = GetPhysicalSource::all()
            .with_logical_source(logical.name.clone())
            .execute(txn)
            .await?
            .into_iter()
            .map(|s| {
                Ok(ffi::SourceDescriptor {
                    id: *s.id,
                    host_addr: s.host_addr.to_string(),
                    source_config_json: serde_json::to_string(&s.source_config)?,
                    parser_config_json: serde_json::to_string(&s.parser_config)?,
                })
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(ffi::ResolvedSource {
            name: logical.name.to_sql(),
            schema_json: serde_json::to_string(&logical.schema)?,
            physical_sources,
        })
    })
}

pub(crate) fn get_sink_descriptor(
    ctx: &PlanningTransaction,
    name: &str,
) -> Result<ffi::SinkDescriptor, String> {
    ctx.execute(async |txn| {
        let found = GetSink::all()
            .with_name(Identifier::parse(name)?)
            .execute(txn)
            .await?;
        let sink = found.into_iter().next().ok_or_else(|| {
            CodedError::new(
                ErrorCode::UnknownSinkName,
                format!("sink '{name}' not found"),
            )
        })?;
        Ok(ffi::SinkDescriptor {
            id: *sink.id,
            name: sink
                .name
                .as_ref()
                .map(Identifier::to_sql)
                .unwrap_or_default(),
            host_addr: sink.host_addr.to_string(),
            schema_json: serde_json::to_string(&sink.schema)?,
            config_json: serde_json::to_string(&sink.config)?,
        })
    })
}

pub(crate) fn contains_query(ctx: &PlanningTransaction, name: &str) -> Result<bool, String> {
    ctx.execute(async |txn| {
        Ok(query::Entity::find()
            .filter(query::Column::Name.eq(Identifier::parse(name)?))
            .filter(query::Column::Dropped.eq(false))
            .one(txn)
            .await?
            .is_some())
    })
}

pub(crate) fn get_ml_model(ctx: &PlanningTransaction, name: &str) -> Result<String, String> {
    ctx.execute(async |txn| {
        let found = GetMlModel::all()
            .with_name(name.to_string())
            .execute(txn)
            .await?;
        let model = found.into_iter().next().ok_or_else(|| {
            CodedError::new(
                ErrorCode::UnknownModelName,
                format!("ml model '{name}' not found"),
            )
        })?;
        Ok(serde_json::json!({
                "name": model.name,
                "path": model.path,
                "imported": model.imported,
                "inputs": model.input_schema,
                "outputs": model.output_schema,
        })
        .to_string())
    })
}

pub(crate) fn get_placement_topology(
    ctx: &PlanningTransaction,
) -> Result<ffi::PlacementTopology, String> {
    ctx.execute(async |txn| {
        let workers = GetWorker::all()
            .with_desired_state(DesiredWorkerState::Active)
            .execute(txn)
            .await?;
        let hosts: HashSet<_> = workers.iter().map(|worker| &worker.host_addr).collect();
        let links = NetworkLinkEntity::find()
            .all(txn)
            .await?
            .into_iter()
            .filter(|link| {
                hosts.contains(&link.source_host_addr) && hosts.contains(&link.target_host_addr)
            })
            .map(|link| ffi::NetworkLink {
                src_addr: link.source_host_addr.to_string(),
                dst_addr: link.target_host_addr.to_string(),
            })
            .collect();

        let mut placement_workers = Vec::with_capacity(workers.len());
        for worker in workers {
            let free = worker.free_capacity(txn).await?;
            placement_workers.push(ffi::PlacementWorker {
                host_addr: worker.host_addr.to_string(),
                data_addr: worker.data_addr.to_string(),
                // An overfull worker has no room, while -1 is reserved for unlimited capacity.
                free_operators: free
                    .map_or(-1, |free| i32::try_from(free.max(0)).unwrap_or(i32::MAX)),
            });
        }
        Ok(ffi::PlacementTopology {
            workers: placement_workers,
            links,
        })
    })
}

pub(crate) fn create_anonymous_source(
    ctx: &PlanningTransaction,
    internal: bool,
    source_type: &str,
    source_config_json: &str,
    parser_config_json: &str,
    host_addr: &str,
) -> Result<ffi::RegisteredConnector, String> {
    ctx.execute(async |txn| {
        let source = CreateAnonymousSource {
            source_type: source_type.parse()?,
            source_config: serde_json::from_str(source_config_json)?,
            parser_config: serde_json::from_str(parser_config_json)?,
            host_addr: host_addr
                .parse()
                .map_err(|err| CodedError::new(ErrorCode::InvalidConfigParameter, err))?,
            internal,
        }
        .execute(txn)
        .await?;
        Ok(ffi::RegisteredConnector {
            id: *source.id,
            host_addr: source.host_addr.to_string(),
        })
    })
}

pub(crate) fn create_anonymous_sink(
    ctx: &PlanningTransaction,
    internal: bool,
    sink_type: &str,
    schema_json: &str,
    config_json: &str,
    host_addr: &str,
) -> Result<ffi::RegisteredConnector, String> {
    ctx.execute(async |txn| {
        let sink = CreateAnonymousSink {
            sink_type: sink_type.parse()?,
            schema: serde_json::from_str(schema_json)?,
            config: serde_json::from_str(config_json)?,
            host_addr: host_addr
                .parse()
                .map_err(|err| CodedError::new(ErrorCode::InvalidConfigParameter, err))?,
            internal,
        }
        .execute(txn)
        .await?;
        Ok(ffi::RegisteredConnector {
            id: *sink.id,
            host_addr: sink.host_addr.to_string(),
        })
    })
}
