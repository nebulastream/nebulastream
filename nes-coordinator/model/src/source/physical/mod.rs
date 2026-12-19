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

pub(crate) mod create;
mod drop;
pub(crate) mod get;

pub use create::{CreateAnonymousSource, CreatePhysicalSource};
pub use drop::DropPhysicalSource;
pub use get::GetPhysicalSource;

use crate::identifier::{QueryId, SourceId};
use crate::name::Identifier;
use crate::source::logical;
use crate::{ConnectorKind, worker};
use sea_orm::entity::prelude::*;
use serde::Serialize;

/// A concrete source placed on a worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "physical_source")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: SourceId,
    /// `None` for anonymous and internal sources.
    pub logical_source: Option<Identifier>,
    pub worker: Identifier,
    /// Free-form connector type for the C++ side, such as `FILE` or `NETWORK`.
    pub source_type: Identifier,
    #[sea_orm(column_type = "Json")]
    pub source_config: Json,
    #[sea_orm(column_type = "Json")]
    pub parser_config: Json,
    pub kind: ConnectorKind,
    /// The query that owns an anonymous or internal source.
    pub query_id: Option<QueryId>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::source::logical::Entity",
        from = "Column::LogicalSource",
        to = "crate::source::logical::Column::Name"
    )]
    LogicalSource,
    #[sea_orm(
        belongs_to = "crate::worker::Entity",
        from = "Column::Worker",
        to = "crate::worker::Column::Name"
    )]
    Worker,
}

impl Related<logical::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::LogicalSource.def()
    }
}

impl Related<worker::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Worker.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    use crate::database::Database;
    use crate::error::{CodedError, ErrorCode, code_of};
    use crate::name::Identifier;
    use crate::source::logical::{CreateLogicalSource, DropLogicalSource};
    use crate::source::physical::{
        CreateAnonymousSource, CreatePhysicalSource, DropPhysicalSource, GetPhysicalSource,
    };
    use crate::worker::CreateWorker;
    use crate::{ConnectorKind, Execute};
    use proptest::prelude::{Strategy, any};
    use test_strategy::proptest;

    #[derive(Debug, Clone, test_strategy::Arbitrary)]
    struct PhysicalSourceWithRefs {
        logical: CreateLogicalSource,
        worker: CreateWorker,
        #[strategy(any::<Identifier>().prop_map(move |source_type| CreatePhysicalSource {
            logical_source: #logical.name.clone(),
            worker: #worker.name.clone(),
            source_type,
            source_config: Default::default(),
            parser_config: Default::default(),
            if_not_exists: false,
        }))]
        physical: CreatePhysicalSource,
    }

    #[proptest(async = "tokio")]
    async fn refs_must_exist(req: PhysicalSourceWithRefs) {
        let db = Database::for_test().await;
        let missing = code_of(req.physical.execute(&db).await);
        assert_eq!(missing, Some(ErrorCode::UnknownSourceName));
        let anonymous = CreateAnonymousSource {
            source_type: req.physical.source_type.clone(),
            source_config: req.physical.source_config.clone(),
            parser_config: req.physical.parser_config.clone(),
            worker: req.physical.worker.clone(),
            internal: false,
        };
        let unplaced = code_of(anonymous.execute(&db).await);
        assert_eq!(unplaced, Some(ErrorCode::UnknownWorker));

        req.logical.execute(&db).await.unwrap();
        let err = req.physical.execute(&db).await.unwrap_err();
        let coded = err.downcast_ref::<CodedError>().unwrap();
        assert_eq!(coded.code, ErrorCode::UnknownWorker);
        assert_eq!(
            coded.msg,
            format!("unknown worker {}", req.worker.name.canonical())
        );

        DropLogicalSource::all().execute(&db).await.unwrap();
        req.worker.execute(&db).await.unwrap();
        let missing = code_of(req.physical.execute(&db).await);
        assert_eq!(missing, Some(ErrorCode::UnknownSourceName));

        req.logical.execute(&db).await.unwrap();
        req.physical.execute(&db).await.unwrap();
        let drop = DropLogicalSource::all().with_name(req.logical.name);
        let blocked = code_of(drop.execute(&db).await);
        assert_eq!(blocked, Some(ErrorCode::CatalogWriteRejected));
    }

    #[proptest(async = "tokio")]
    async fn if_not_exists_matches_definition(req: PhysicalSourceWithRefs) {
        let db = Database::for_test().await;
        req.logical.execute(&db).await.unwrap();
        req.worker.execute(&db).await.unwrap();
        let original = req.physical.execute(&db).await.unwrap();

        let retry = CreatePhysicalSource {
            if_not_exists: true,
            ..req.physical
        };
        assert_eq!(retry.execute(&db).await.unwrap(), original);

        // A different source config, parser config or source type makes a distinct source.
        let variant: crate::name::Config = serde_json::json!({ "variant": 1 }).into();
        let changed = [
            CreatePhysicalSource {
                source_config: variant.clone(),
                ..retry.clone()
            },
            CreatePhysicalSource {
                parser_config: variant,
                ..retry.clone()
            },
            CreatePhysicalSource {
                source_type: Identifier::parse(&format!("\"{}X\"", retry.source_type.canonical()))
                    .unwrap(),
                ..retry.clone()
            },
        ];
        for (count, request) in changed.into_iter().enumerate() {
            assert_ne!(request.execute(&db).await.unwrap().id, original.id);
            let all = GetPhysicalSource::all().execute(&db).await.unwrap();
            assert_eq!(all.len(), count + 2);
        }
    }

    #[proptest(async = "tokio")]
    async fn filters_select_one_of_several(req: PhysicalSourceWithRefs, internal: bool) {
        let db = &Database::for_test().await;
        let other_logical = CreateLogicalSource {
            name: Identifier::parse(&format!("\"{}_\"", req.logical.name.canonical())).unwrap(),
            ..req.logical.clone()
        };
        req.logical.execute(db).await.unwrap();
        other_logical.execute(db).await.unwrap();
        req.worker.execute(db).await.unwrap();
        let first = req.physical.execute(db).await.unwrap();
        assert_eq!(first.source_type, req.physical.source_type);
        let second = CreatePhysicalSource {
            logical_source: other_logical.name,
            ..req.physical.clone()
        };
        let second = second.execute(db).await.unwrap();
        let anonymous = CreateAnonymousSource {
            source_type: req.physical.source_type,
            source_config: req.physical.source_config,
            parser_config: req.physical.parser_config,
            worker: req.physical.worker,
            internal,
        };
        let anonymous = anonymous.execute(db).await.unwrap();
        assert_eq!(anonymous.kind == ConnectorKind::Internal, internal);

        let get = |request: GetPhysicalSource| async move { request.execute(db).await.unwrap() };
        let all = GetPhysicalSource::all;
        let by_logical = all().with_logical_source(req.logical.name.clone());
        assert_eq!(get(by_logical).await, [first.clone()]);
        assert_eq!(get(all().with_id(second.id)).await, [second.clone()]);
        assert_eq!(
            get(all().with_kind(anonymous.kind)).await,
            [anonymous.clone()]
        );
        assert_eq!(get(all().on_worker(req.worker.name)).await.len(), 3);

        let by_logical = DropPhysicalSource::all().with_logical_source(req.logical.name);
        assert_eq!(by_logical.execute(db).await.unwrap(), [first]);
        let by_id = DropPhysicalSource::all().with_id(second.id);
        assert_eq!(by_id.execute(db).await.unwrap(), [second]);
        assert_eq!(get(all()).await, [anonymous]);
    }

    #[proptest(async = "tokio")]
    async fn identical_anonymous_sources(req: PhysicalSourceWithRefs, internal: bool) {
        let db = Database::for_test().await;
        req.worker.execute(&db).await.unwrap();
        let anonymous = CreateAnonymousSource {
            source_type: req.physical.source_type,
            source_config: req.physical.source_config,
            parser_config: req.physical.parser_config,
            worker: req.physical.worker,
            internal,
        };

        let first = anonymous.execute(&db).await.unwrap();
        let second = anonymous.execute(&db).await.unwrap();

        assert_ne!(first.id, second.id);
        assert_eq!((first.logical_source, second.logical_source), (None, None));
    }
}
