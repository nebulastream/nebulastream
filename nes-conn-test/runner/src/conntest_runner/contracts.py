# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The loader contract.
A loader is the only code that a connector adds to the framework, and it does only backend IO.

Loaders subclass these bases, so a missing method fails at construction, and discovery finds a loader by its base class.
``rows`` and ``schema`` are typed ``Any``, so each loader can declare precise types without a contravariance clash.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class Loader(ABC):
    # ``bad_endpoint`` opens the connector against this endpoint instead of ``endpoint``.
    # A connector whose endpoint is not ``host:port``, such as a device path, overrides it with one of its own kind,
    # so that the scenario fails on an endpoint the connector can parse.
    dead_endpoint: str = "127.0.0.1:1"
    # The fault proxy forwards the connector's connection to this port on the host of ``endpoint`` and listens on the same port number.
    # When it is None, the proxy forwards to ``endpoint`` and listens on a port that toxiproxy chooses.
    # It must be below the ephemeral range, which starts at 32768, because toxiproxy's own connections use that range.
    # A Kafka broker tells its clients which address to connect to after their first request,
    # so its loader sets this to a listener that gives out the proxy's address, such as `toxiproxy:19092` for port 19092.
    # Without it, the connector would leave the proxy after its first request.
    link_port: int | None = None

    def __init__(self, endpoint: str | None) -> None:
        """``endpoint`` is the compose service's address, such as ``broker:1883``.

        A connector without a compose service gets None, and its loader sets ``endpoint`` to a server that it starts itself.
        A subclass can take keyword arguments after ``endpoint``, which a binding passes for one config.
        """
        self.endpoint = endpoint

    @abstractmethod
    def config_overrides(self, *, target: str, endpoint: str) -> dict[str, str | int]:
        """Maps the per-test ``endpoint`` and ``target`` onto the keys that the ``.nesql`` declares.

        An int is written as a bare number and a str as a quoted string, matching the type of the config field.
        """

    @abstractmethod
    def setup(self, *, target: str, schema: Any) -> None:
        """Prepares the backend before a source opens or a sink starts.

        It is always called, so a loader with nothing to prepare implements it empty.
        """


class SourceLoader(Loader):
    @abstractmethod
    def seed_batch(self, rows: Any, *, target: str) -> None:
        """A connector whose wire format is JSON serializes the rows with the framework's JSONL codec, not its own."""

    def wait_seeded(self) -> None:  # noqa: B027  # an optional hook, not an abstract method
        """Returns once every seeded batch has reached the backend.

        A scenario that measures how long the source holds data back calls this method before the source reads,
        so that the time the data spends in flight does not count as held back.
        A loader whose ``seed_batch`` returns only after the backend has the rows keeps this default.
        """


class SinkLoader(Loader):
    """The loader of a sink reads back what the sink wrote."""

    @abstractmethod
    def read_back(self, *, target: str, schema: Any, n_rows: int, timeout_s: float) -> list[Any]:
        """Returns the rows that the sink wrote to ``target``, as typed tuples in any order.

        It is called after the sink has stopped.
        ``timeout_s`` is the harness's step timeout, which bounds a read-back as it bounds any step.
        A connector whose wire format is JSON parses the records with the framework's JSONL codec, not its own.
        ``n_rows`` is the number of rows the sink received.
        A loader whose backend has no end of stream can stop after that many, but then it does not see extra rows.
        """
