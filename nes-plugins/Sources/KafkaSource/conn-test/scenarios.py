# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Connection-test scenarios for the Kafka source.

The host reads this module without the loader, so the module holds only data.
The source consumes a partition from its start, so a scenario can seed before or after OPEN.
"""

from conntest_runner.scenario_bindings.source import (
    bad_endpoint,
    close_while_reading,
    empty,
    full_buffer_not_held,
    partial_buffer_held,
    silent_link,
    slow_link,
    transfer_1_buffer,
    transfer_n_buffers,
)

SCENARIOS = [
    transfer_1_buffer("basic.nesql"),
    # Only this transfer also covers the multi-column schema.
    transfer_n_buffers("basic.nesql", "multicol.nesql"),
    # No FILL follows the OPEN, so the source opens and closes without a read.
    empty("basic.nesql"),
    # open() asks the broker for the topic's metadata, which fails after 5 s, and rethrows it as CannotOpenSource (4002).
    bad_endpoint("basic.nesql", error=4002),
    # The read waits for the one-day flush interval, so only the stop request ends it.
    close_while_reading("no_flush.nesql"),
    # One full buffer is emitted, while the one-day flush interval holds back the partly filled remainder.
    full_buffer_not_held("no_flush.nesql"),
    # A partly filled buffer is held back for the whole 2 s interval that short_flush.nesql sets.
    partial_buffer_held("short_flush.nesql", flush_interval_ms=2000),
    slow_link("basic.nesql"),
    silent_link("basic.nesql"),
]
