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

use crate::worker_client::remote::connect;
use model::identifier::QueryFragmentId;
use model::worker::endpoint::NetworkAddr;

/// Turns tracing of the fragment on or off on the worker, which also turns recording of the event trace on when it turns tracing on.
/// Without a fragment, it turns recording of the event trace on or off for the whole worker.
pub async fn set_event_tracing(
    addr: NetworkAddr,
    fragment: Option<QueryFragmentId>,
    enabled: bool,
) -> anyhow::Result<()> {
    connect(addr)
        .await?
        .set_event_tracing(fragment, enabled)
        .await
}
