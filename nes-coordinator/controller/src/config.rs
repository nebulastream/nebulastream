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

use std::time::Duration;

/// How long the controller waits between catalog reads when no wake-up arrives.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) const REMOTE_STATUS_INTERVAL: Duration = Duration::from_secs(5);

/// The status request of an in-process worker is an FFI call, so a round costs little more than its two catalog reads.
pub(crate) const EMBEDDED_STATUS_INTERVAL: Duration = Duration::from_millis(50);

/// The first delay before the next round when the worker lists a fragment that has started but does not run yet.
pub(crate) const MIN_STARTING_DELAY: Duration = Duration::from_millis(50);

/// Minimum time between two catalog writes that only mark running fragments as observed.
/// Every round of an in-process worker with a running fragment would write to the catalog otherwise.
pub(crate) const OBSERVATION_WRITE_INTERVAL: Duration = Duration::from_secs(1);

/// A start that fails transiently repeats after one status interval, so a remote fragment fails after a few minutes of such failures.
pub(crate) const MAX_FAILED_STARTS: usize = 40;

/// The number of consecutive failed status requests that marks a worker unreachable, or completes the removal of a removed worker.
pub(crate) const MAX_FAILED_STATUS_REQUESTS: usize = 3;

pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) const VERSION_TIMEOUT: Duration = Duration::from_secs(3);

/// Bounds every call to a remote worker, including a start, and the worker replies to a start only after it has compiled the fragment.
/// A start that exceeds it goes on at the worker, so its repeat finds the fragment already accepted.
pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(2);
