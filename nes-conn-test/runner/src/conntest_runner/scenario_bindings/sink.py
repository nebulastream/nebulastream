# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The scenarios that a sink can bind: the shared ones, and those about the buffers that a sink receives."""

from __future__ import annotations

from conntest_runner.discovery import Kind, Scenario
from conntest_runner.scenario_bindings import _shared
from conntest_runner.scenario_bindings._shared import *  # noqa: F403

__all__ = [
    "buffer_without_tuples",
    "connection_lost_with_queued_buffers",
]
__all__ += _shared.__all__


def buffer_without_tuples(*globs: str) -> Scenario:
    return Scenario("buffer_without_tuples", configs=list(globs), kind=Kind.SINK)


def connection_lost_with_queued_buffers(config: str) -> Scenario:
    """Bind a config whose limits are small enough that the sink queues the buffers that it cannot hand over."""
    return Scenario("connection_lost_with_queued_buffers", config=config, kind=Kind.SINK)
