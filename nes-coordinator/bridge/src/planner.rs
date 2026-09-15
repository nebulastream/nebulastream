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

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    struct PlannedQueryFragment {
        host_addr: String,
        plan: Vec<u8>,
        num_operators: i32,
    }

    /// The result of planning one statement.
    /// The other fields are only meaningful when `error` is empty.
    struct PlannedStatement {
        error: BridgeError,
        /// The statement for the coordinator to execute, as JSON.
        statement_json: String,
        /// The optimized plan of a query before placement, as protobuf bytes.
        /// Empty for every other statement.
        global_plan: Vec<u8>,
        /// The per-worker plans of a query, each as protobuf bytes.
        /// Empty for every other statement.
        fragments: Vec<PlannedQueryFragment>,
    }

    unsafe extern "C++" {
        include!("nes-coordinator-bridge/error.h");
        include!("nes-coordinator-bridge/catalog.h");
        include!("PlannerBridge.hpp");

        type BridgeError = crate::error::ffi::BridgeError;
        type PlanningTransaction = crate::catalog::PlanningTransaction;

        type PlannerBridge;
        fn plan(
            self: &PlannerBridge,
            ctx: &PlanningTransaction,
            sql: &str,
        ) -> Result<PlannedStatement>;
    }

    impl UniquePtr<PlannerBridge> {}
}

// SAFETY: The C++ handle owns immutable settings and no thread-affine state.
// Each plan call uses its own planner and catalog transaction.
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
            plan: f.plan,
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
        let ctx = PlanningTransaction::new(txn, self.rt_handle.clone());

        let planned = self.bridge.plan(&ctx, sql);
        if let Some(error) = ctx.catalog_error.into_inner() {
            return Err(error);
        }
        let planned = planned?;
        if let Some(failure) = planned.error.into_error() {
            return Err(failure.into());
        }
        let mut statement: ParsedStatement = serde_json::from_str(&planned.statement_json)?;

        if let ParsedStatement::CreateQuery(ref mut q) = statement {
            q.global_plan = planned.global_plan;
            q.fragments = planned
                .fragments
                .into_iter()
                .map(CreateQueryFragment::try_from)
                .collect::<Result<_>>()?;
        }

        Ok((statement, ctx.txn))
    }
}
