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

//! Catalog lookups and writes for the C++ optimizer during the planning of a statement.
//! They all run on the transaction of the request that is being planned,
//! so the optimizer reads the writes of that request and a rollback undoes them.
//! The optimizer thread has no async runtime, so each call blocks on the runtime of the request.
//! Every source, sink and query name in these calls is in SQL form, as described in `nes-coordinator/model/src/name.rs`.

use model::Execute;
use model::error::{CodedError, ErrorCode};
use model::identifier::SourceId;
use model::ml_model::GetMlModel;
use model::name::Identifier;
use model::query;
use model::sink::{CreateAnonymousSink, GetSink};
use model::source::logical::GetLogicalSource;
use model::source::physical::{CreateAnonymousSource, GetPhysicalSource};
use model::worker::Entity as WorkerEntity;
use model::worker::network_link::Entity as NetworkLinkEntity;
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter};
use serde_json::{Map, Value as Json, from_value, json};
use std::collections::HashSet;
use tokio::runtime::Handle;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    struct RegisteredConnector {
        id: i64,
        host_addr: String,
    }

    struct PlacementWorker {
        host_addr: String,
        data_addr: String,
        /// The worker's remaining operator capacity, -1 when the worker has no limit.
        free_operators: i64,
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

        /// A JSON array with one object per physical source, each in the reflected form of the C++ source descriptor.
        fn resolve_source(cx: &PlanningTransaction, name: &str) -> Result<String>;
        /// One JSON object in the reflected form of the C++ input formatter descriptor of the physical source.
        fn get_input_formatter(cx: &PlanningTransaction, physical_source_id: i64)
        -> Result<String>;
        /// One JSON object in the reflected form of the C++ sink descriptor.
        fn get_sink_descriptor(cx: &PlanningTransaction, name: &str) -> Result<String>;
        fn get_placement_topology(cx: &PlanningTransaction) -> Result<PlacementTopology>;
        /// One JSON object with the keys `name`, `path`, `imported`, `inputs` and `outputs`.
        fn get_ml_model(cx: &PlanningTransaction, name: &str) -> Result<String>;
        fn contains_query(cx: &PlanningTransaction, name: &str) -> Result<bool>;
        fn create_anonymous_source(
            cx: &PlanningTransaction,
            internal: bool,
            source_type: &str,
            source_config_json: &str,
            parser_config_json: &str,
            host_addr: &str,
        ) -> Result<RegisteredConnector>;
        fn create_anonymous_sink(
            cx: &PlanningTransaction,
            internal: bool,
            sink_type: &str,
            schema_json: &str,
            config_json: &str,
            host_addr: &str,
        ) -> Result<RegisteredConnector>;
    }
}

/// The optimizer's catalog access during one planning call.
/// The request gets its transaction back after the call.
pub struct PlanningTransaction {
    pub(crate) txn: DatabaseTransaction,
    pub(crate) handle: Handle,
}

impl PlanningTransaction {
    /// A failure leaves as text, because cxx throws the `Err` of a Rust function as a C++ exception with only a message.
    /// The exception passes through the optimizer and returns to Rust as the error of the planning call.
    /// The decoder in `error.rs` parses this text, so the failure keeps its code on that way.
    pub(crate) fn execute<T>(
        &self,
        operation: impl AsyncFnOnce(&DatabaseTransaction) -> anyhow::Result<T>,
    ) -> Result<T, String> {
        self.handle.block_on(operation(&self.txn)).map_err(|error| {
            let code = match error.downcast_ref::<CodedError>() {
                Some(coded) => coded.code,
                None if error.is::<sea_orm::DbErr>() => ErrorCode::CatalogUnavailable,
                None => ErrorCode::UnknownException,
            };
            format!("({}): {error:#}", code as u16)
        })
    }
}

pub(crate) fn resolve_source(cx: &PlanningTransaction, name: &str) -> Result<String, String> {
    cx.execute(async |txn| {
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
        let descriptors = GetPhysicalSource::all()
            .with_logical_source(logical.name.clone())
            .execute(txn)
            .await?
            .into_iter()
            .map(|source| {
                // The stored options already use the keys of the C++ descriptor, so only the values of the other columns are missing.
                let mut descriptor: Map<String, Json> = from_value(source.source_config)?;
                descriptor.insert("physicalSourceId".to_string(), json!(*source.id));
                descriptor.insert("schema".to_string(), logical.schema.clone());
                descriptor.insert("host".to_string(), json!(source.host_addr.to_string()));
                descriptor.insert(
                    "logicalSourceName".to_string(),
                    json!(logical.name.to_sql()),
                );
                Ok(Json::Object(descriptor))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Json::Array(descriptors).to_string())
    })
}

pub(crate) fn get_input_formatter(
    cx: &PlanningTransaction,
    physical_source_id: i64,
) -> Result<String, String> {
    cx.execute(async |txn| {
        let source = GetPhysicalSource::all()
            .with_id(SourceId::from(physical_source_id))
            .execute(txn)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| {
                CodedError::new(
                    ErrorCode::UnknownSourceName,
                    format!("physical source {physical_source_id} not found"),
                )
            })?;
        Ok(source.parser_config.to_string())
    })
}

pub(crate) fn get_sink_descriptor(cx: &PlanningTransaction, name: &str) -> Result<String, String> {
    cx.execute(async |txn| {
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
        let mut descriptor: Map<String, Json> = from_value(sink.config)?;
        descriptor.insert("sinkId".to_string(), json!(*sink.id));
        descriptor.insert(
            "name".to_string(),
            json!(sink.name.as_ref().map(Identifier::to_sql)),
        );
        descriptor.insert("schema".to_string(), sink.schema);
        descriptor.insert("host".to_string(), json!(sink.host_addr.to_string()));
        // The C++ sink descriptor is a variant, and the reflection reads a variant as its index and its value.
        // Index 0 is the sink with a name.
        Ok(json!({"index": 0, "value": descriptor}).to_string())
    })
}

pub(crate) fn contains_query(cx: &PlanningTransaction, name: &str) -> Result<bool, String> {
    cx.execute(async |txn| {
        Ok(query::Entity::find()
            .filter(query::Column::Name.eq(Identifier::parse(name)?))
            .filter(query::Column::Dropped.eq(false))
            .one(txn)
            .await?
            .is_some())
    })
}

pub(crate) fn get_ml_model(cx: &PlanningTransaction, name: &str) -> Result<String, String> {
    cx.execute(async |txn| {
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
    cx: &PlanningTransaction,
) -> Result<ffi::PlacementTopology, String> {
    cx.execute(async |txn| {
        let workers = WorkerEntity::get_placeable(txn).await?;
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
                free_operators: free.map_or(-1, |free| free.max(0)),
            });
        }
        Ok(ffi::PlacementTopology {
            workers: placement_workers,
            links,
        })
    })
}

pub(crate) fn create_anonymous_source(
    cx: &PlanningTransaction,
    internal: bool,
    source_type: &str,
    source_config_json: &str,
    parser_config_json: &str,
    host_addr: &str,
) -> Result<ffi::RegisteredConnector, String> {
    cx.execute(async |txn| {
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
    cx: &PlanningTransaction,
    internal: bool,
    sink_type: &str,
    schema_json: &str,
    config_json: &str,
    host_addr: &str,
) -> Result<ffi::RegisteredConnector, String> {
    cx.execute(async |txn| {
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
