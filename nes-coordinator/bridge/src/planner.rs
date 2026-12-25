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

use anyhow::{Result, anyhow};
use model::query::query_fragment::CreateQueryFragment;
use model::statement::ParsedStatement;
use request_handler::SqlPlanner;
use sea_orm::DatabaseTransaction;

use crate::catalog::PlanningTransaction;
use crate::error::coded;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    struct PlannedQueryFragment {
        host_addr: String,
        plan: UniquePtr<CxxString>,
        num_operators: i32,
    }

    /// The result of planning one statement.
    struct PlannedStatement {
        /// The statement for the coordinator to execute, as JSON.
        statement_json: String,
        /// Only new queries have a plan.
        /// The catalog stores the same protobuf bytes that the planner places.
        global_plan: UniquePtr<CxxString>,
    }

    /// Placement can add network sources and sinks, so their IDs are only available after placement.
    struct QueryPlacement {
        fragments: Vec<PlannedQueryFragment>,
        source_ids: Vec<i64>,
        sink_ids: Vec<i64>,
    }

    unsafe extern "C++" {
        // Required for the `Result` functions below, although nothing refers to it: see the comment in the header.
        include!("BridgeError.hpp");
        include!("PlannerBridge.hpp");

        type PlanningTransaction = crate::catalog::PlanningTransaction;

        type PlannerBridge;
        fn plan(
            self: &PlannerBridge,
            cx: &PlanningTransaction,
            sql: &str,
        ) -> Result<PlannedStatement>;
        fn place(
            self: &PlannerBridge,
            cx: &PlanningTransaction,
            global_plan: &[u8],
        ) -> Result<QueryPlacement>;
    }

    impl UniquePtr<PlannerBridge> {}
}

// SAFETY: The C++ handle owns immutable settings and no thread-affine state.
// Each request has its own catalog transaction for planning and placement.
unsafe impl Send for ffi::PlannerBridge {}
unsafe impl Sync for ffi::PlannerBridge {}

impl TryFrom<ffi::PlannedQueryFragment> for CreateQueryFragment {
    type Error = anyhow::Error;

    fn try_from(f: ffi::PlannedQueryFragment) -> Result<Self> {
        let host_addr = f.host_addr.parse().map_err(|err: String| {
            anyhow!(
                "the planner placed a fragment on '{}', which is not a worker address: {err}",
                f.host_addr
            )
        })?;
        Ok(Self {
            host_addr,
            plan: f.plan.as_bytes().to_vec(),
            num_operators: f.num_operators,
        })
    }
}

/// Plans SQL in the C++ optimizer, with the request's transaction lent to it as the catalog.
pub(crate) struct FfiSqlPlanner {
    pub(crate) rt_handle: tokio::runtime::Handle,
    pub(crate) bridge: cxx::UniquePtr<ffi::PlannerBridge>,
}

impl SqlPlanner for FfiSqlPlanner {
    fn plan(
        &self,
        txn: DatabaseTransaction,
        sql: &str,
    ) -> Result<(ParsedStatement, DatabaseTransaction)> {
        let cx = PlanningTransaction {
            txn,
            handle: self.rt_handle.clone(),
        };

        let planned = self.bridge.plan(&cx, sql).map_err(coded)?;
        let mut statement: ParsedStatement = serde_json::from_str(&planned.statement_json)?;

        if let ParsedStatement::CreateQuery(q) = &mut statement
            && let Some(global_plan) = planned.global_plan.as_ref()
        {
            q.global_plan = global_plan.as_bytes().to_vec();
            let placement = self.bridge.place(&cx, &q.global_plan).map_err(coded)?;
            q.fragments = placement
                .fragments
                .into_iter()
                .map(CreateQueryFragment::try_from)
                .collect::<Result<_>>()?;
            q.source_ids = placement.source_ids.into_iter().map(Into::into).collect();
            q.sink_ids = placement.sink_ids.into_iter().map(Into::into).collect();
        }

        Ok((statement, cx.txn))
    }
}
