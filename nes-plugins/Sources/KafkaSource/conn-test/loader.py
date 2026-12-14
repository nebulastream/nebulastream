# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Seeds the Kafka source by producing to the topic that it consumes.

The loader creates each test's topic with one partition, because the broker creates none for a consumer, so the source's order is the topic's.
Each row is one message, and the source appends its delimiter to each,
so the source delivers exactly the JSONL that the framework compares against.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from conntest_runner.contracts import SourceLoader
from conntest_runner.datamodel import NativeColumn, rows_to_jsonl

if TYPE_CHECKING:
    from collections.abc import Iterable

_ADMIN_TIMEOUT_S = 30.0
_FLUSH_TIMEOUT_S = 60.0


class KafkaSourceLoader(SourceLoader):
    """Discovery picks the only concrete loader class in this module, so the class can have any name."""

    # The broker's listener that gives out the fault proxy's address, see conn-test/compose.yaml.
    link_port = 19092

    def __init__(self, endpoint: str | None) -> None:
        if endpoint is None:
            raise ValueError("the Kafka loader needs the broker endpoint from conn-test/compose.yaml")
        super().__init__(endpoint)
        self._schema: list[NativeColumn] = []
        self._admin = AdminClient({"bootstrap.servers": endpoint})
        self._producer = Producer({"bootstrap.servers": endpoint})

    def config_overrides(self, *, target: str, endpoint: str) -> dict[str, str]:
        # Every test consumes as a group of its own, so no test starts at another's committed offsets.
        return {"BROKERS": endpoint, "TOPIC": target, "GROUP_ID": target}

    def setup(self, *, target: str, schema: list[NativeColumn] | None = None) -> None:
        self._schema = schema or []
        created = self._admin.create_topics([NewTopic(target, num_partitions=1, replication_factor=1)], operation_timeout=_ADMIN_TIMEOUT_S)
        created[target].result(_ADMIN_TIMEOUT_S)

    def seed_batch(self, rows: Iterable[tuple[Any, ...]], *, target: str) -> None:
        """Returns once the broker has acknowledged every message, so a following FILL can read all of them."""
        errors: list[Any] = []

        def on_delivery(error: Any, _message: object) -> None:
            if error is not None:
                errors.append(error)

        for line in rows_to_jsonl(self._schema, rows).splitlines():
            self._producer.produce(target, line, on_delivery=on_delivery)
            self._producer.poll(0)
        if self._producer.flush(_FLUSH_TIMEOUT_S) > 0:
            raise TimeoutError(f"the broker did not acknowledge every message on {target!r} within {_FLUSH_TIMEOUT_S}s")
        if errors:
            raise KafkaException(errors[0])
