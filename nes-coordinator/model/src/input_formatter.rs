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

//! The input formatter types are built into the system and are not catalog entries.
//! The planner lists their options from its registry, so a statement carries them and reads nothing from the catalog.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetInputFormatter {
    pub options: Vec<InputFormatterOption>,
}

/// One option of an input formatter type. `default_value` is `None` for an option without a default.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InputFormatterOption {
    pub r#type: String,
    pub option: String,
    pub default_value: Option<String>,
    pub description: String,
}
