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

use sea_orm::{DeriveActiveEnum, EnumIter};
use serde::{Deserialize, Serialize};
use strum::Display;

/// The user's intent persists across fragment failures.
#[derive(
    Clone, Copy, Debug, Display, PartialEq, Eq, EnumIter, DeriveActiveEnum, Serialize, Deserialize,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum DesiredQueryState {
    /// Run until the input ends.
    Completed,
    /// Stop and keep the query for a later restart.
    Stopped,
    /// Release the name immediately and delete the query once all fragments terminate.
    Dropped,
}

/// All fragments of a placement share one mode, including those on workers that reconnect later.
#[derive(
    Clone,
    Copy,
    Debug,
    Display,
    PartialEq,
    Eq,
    Hash,
    EnumIter,
    DeriveActiveEnum,
    Serialize,
    Deserialize,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum StopMode {
    /// Let sinks flush their data, even if a write blocks.
    Graceful,
    /// Skip the pipelines' stop hooks and discard pending work.
    Hard,
}

/// The observed state of the current placement.
/// A trigger updates it whenever a fragment changes state.
#[derive(
    Clone, Copy, Debug, Display, PartialEq, Eq, EnumIter, DeriveActiveEnum, Serialize, Deserialize,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum QueryState {
    Pending,
    Started,
    Running,
    Completed,
    Stopped,
    Failed,
}

impl QueryState {
    pub const TERMINAL: [Self; 3] = [Self::Completed, Self::Stopped, Self::Failed];

    /// A failed query counts as terminated even while the controller is stopping its remaining fragments.
    pub fn is_terminal(&self) -> bool {
        Self::TERMINAL.contains(self)
    }

    pub fn ended_early(&self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }
}
