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

mod create;
mod drop;
mod get;

pub use create::{CreateAnonymousSink, CreateSink};
pub use drop::DropSink;
pub use get::GetSink;

use crate::identifier::{QueryId, SinkId};
use crate::name::Identifier;
use crate::worker::endpoint::NetworkAddr;
use crate::{ConnectorKind, worker};
use sea_orm::entity::prelude::*;
use serde::Serialize;

/// A query output, placed on one worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "sink")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: SinkId,
    /// `None` for anonymous and internal sinks, and required for shared ones.
    #[sea_orm(unique)]
    pub name: Option<Identifier>,
    pub host_addr: NetworkAddr,
    /// Free-form connector type for the C++ side, such as `VOID` or `NETWORK`.
    pub sink_type: Identifier,
    #[sea_orm(column_type = "JsonBinary")]
    pub schema: Json,
    #[sea_orm(column_type = "JsonBinary")]
    pub config: Json,
    pub kind: ConnectorKind,
    /// The query that owns an anonymous or internal sink.
    pub query_id: Option<QueryId>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::worker::Entity",
        from = "Column::HostAddr",
        to = "crate::worker::Column::HostAddr"
    )]
    Worker,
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
    use crate::error::{ErrorCode, code_of};
    use crate::name::Identifier;
    use crate::sink::{CreateAnonymousSink, CreateSink, DropSink, GetSink};
    use crate::worker::CreateWorker;
    use crate::{ConnectorKind, Execute};
    use proptest::prelude::{Strategy, any};
    use test_strategy::proptest;

    #[derive(Debug, Clone, test_strategy::Arbitrary)]
    struct SinkWithRefs {
        worker: CreateWorker,
        #[strategy((any::<Identifier>(), any::<Identifier>()).prop_map(move |(name, sink_type)| CreateSink {
            name,
            host_addr: #worker.host_addr.clone(),
            sink_type,
            schema: Default::default(),
            config: Default::default(),
            if_not_exists: false,
        }))]
        sink: CreateSink,
    }

    #[proptest(async = "tokio")]
    async fn create_rules(req: SinkWithRefs) {
        let db = Database::for_test().await;
        let unplaced = code_of(req.sink.execute(&db).await);
        assert_eq!(unplaced, Some(ErrorCode::UnknownWorker));
        req.worker.execute(&db).await.unwrap();
        let original = req.sink.execute(&db).await.unwrap();
        assert_eq!(original.sink_type, req.sink.sink_type);
        let taken = code_of(req.sink.execute(&db).await);
        assert_eq!(taken, Some(ErrorCode::SinkAlreadyExists));

        let mut retry = CreateSink {
            schema: serde_json::json!({"different": "schema"})
                .try_into()
                .unwrap(),
            config: serde_json::json!({"different": "config"})
                .try_into()
                .unwrap(),
            if_not_exists: true,
            ..req.sink
        };
        assert_eq!(retry.execute(&db).await.unwrap(), original);

        retry.name = Identifier::parse(&format!("\"{}_\"", retry.name.canonical())).unwrap();
        let new = retry.execute(&db).await.unwrap();
        assert_ne!(new.id, original.id);
        assert_eq!(new.name.as_ref(), Some(&retry.name));
    }

    #[proptest(async = "tokio")]
    async fn filters_select_one_of_several(req: SinkWithRefs, internal: bool) {
        let db = &Database::for_test().await;
        req.worker.execute(db).await.unwrap();
        let first = req.sink.execute(db).await.unwrap();
        let other = CreateSink {
            name: Identifier::parse(&format!("\"{}_\"", req.sink.name.canonical())).unwrap(),
            ..req.sink.clone()
        };
        let second = other.execute(db).await.unwrap();
        let anonymous = CreateAnonymousSink {
            sink_type: req.sink.sink_type,
            schema: req.sink.schema,
            config: req.sink.config,
            host_addr: req.sink.host_addr,
            internal,
        };
        let anonymous = anonymous.execute(db).await.unwrap();
        assert_eq!(anonymous.kind == ConnectorKind::Internal, internal);

        let get = |request: GetSink| async move { request.execute(db).await.unwrap() };
        let by_kind = GetSink {
            kind: Some(anonymous.kind),
            ..GetSink::all()
        };
        assert_eq!(
            get(GetSink::all().with_name(req.sink.name)).await,
            [first.clone()]
        );
        assert_eq!(
            get(GetSink::all().with_id(second.id)).await,
            [second.clone()]
        );
        assert_eq!(get(by_kind).await, [anonymous.clone()]);
        assert_eq!(get(GetSink::all()).await.len(), 3);

        let by_id = DropSink {
            id: Some(first.id),
            name: None,
        };
        assert_eq!(by_id.execute(db).await.unwrap(), [first]);
        let by_name = DropSink {
            name: second.name.clone(),
            id: None,
        };
        assert_eq!(by_name.execute(db).await.unwrap(), [second]);
        assert_eq!(get(GetSink::all()).await, [anonymous]);
        other.execute(db).await.unwrap();
    }

    #[proptest(async = "tokio")]
    async fn identical_inline_sinks(req: SinkWithRefs, internal: bool) {
        let db = Database::for_test().await;
        req.worker.execute(&db).await.unwrap();
        let anonymous = CreateAnonymousSink {
            sink_type: req.sink.sink_type,
            schema: req.sink.schema,
            config: req.sink.config,
            host_addr: req.sink.host_addr,
            internal,
        };

        let first = anonymous.execute(&db).await.unwrap();
        let second = anonymous.execute(&db).await.unwrap();

        assert_ne!(first.id, second.id);
        assert_eq!((first.name, second.name), (None, None));
    }
}
