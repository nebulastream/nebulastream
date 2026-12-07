# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The interface to an engine: what the engine gets (the contract, run.json), what NES runs for it (deployment.sql), and
how the suite runs an adapter. Uses the fake SDK of test_roles, so no Docker is needed."""

import itertools
import json
from pathlib import Path

import pytest
from test_roles import fake_sdk

from harness.spe import Engine
from pong.app import Config, make_run
from pong.streams import LOCATION_FIELDS, ROLES, SCORE_MODES, Params
from spes.nes import NesSpe, implementation


@pytest.mark.parametrize("role, score", list(itertools.product(ROLES, SCORE_MODES)))
def test_nes_writes_exactly_the_streams_of_the_contract(role, score):
    """A TCP sink per output stream, at its port, with its fields in its order, and no other TCP sink."""
    run = make_run(Config(nes=role, nes_score=score, nes_locations=("ball",)), Path("run"))
    out = [s for s in run.streams.values() if s.direction == "out"]
    expected = {"features", "events", "stats", "reaction"}
    expected |= {"score"} if score != "off" else set()
    expected |= {"cmd_award"} if role in ("referee", "both") else set()
    expected |= {"cmd_p2"} if role in ("player", "both") else set()
    assert {s.name for s in out} == expected
    d = implementation(run)
    tcp = {s["config"]["SOCKET_PORT"]: s for s in d.sinks if s["type"] == "TCP"}
    assert sorted(tcp) == sorted(s.port for s in out)
    for s in out:
        assert [name.lower() for name in tcp[s.port]["schema"]] == list(s.fields), s.name
    loc = next(src for src in d.sources if src["name"] == "loc_ball")
    assert list(loc["schema"]) == list(LOCATION_FIELDS) and loc["config"]["SOCKET_PORT"] == run.streams["loc_ball"].port


def test_the_run_directory_shows_what_the_engine_gets_and_runs(tmp_path):
    log = []
    run = make_run(Config(nes="both", nes_score="count", nes_locations=("p1",)), tmp_path)
    engine = Engine(NesSpe("image", sdk=fake_sdk(log)), run)
    assert engine.deploy() and engine.status == "running", engine.error
    saved = json.loads((tmp_path / "run.json").read_text())
    assert Params.from_json(saved["params"]) == Params(role="both", score="count", locations=("p1",))
    assert [s["name"] for s in saved["streams"]] == list(run.streams)
    sql = (tmp_path / "deployment.sql").read_text()
    d = implementation(run)
    for src in d.sources:
        assert f"CREATE LOGICAL SOURCE {src['name']}(" in sql and f"CREATE PHYSICAL SOURCE FOR {src['name']} TYPE {src['type']} SET(" in sql
    for sink in d.sinks:
        assert f"CREATE SINK {sink['name']}(" in sql
    assert "'tcp://host.docker.internal:27000' AS VIDEO_SOURCE.\"URL\"" in sql and "'NATIVE' AS INPUT_FORMATTER.\"TYPE\"" in sql
    assert "27100 AS TCP_SINK.\"SOCKET_PORT\"" in sql and "'JSON' AS OUTPUT_FORMATTER.\"TYPE\"" in sql
    # Every query, in the order the adapter started them.
    started = [entry[2] for entry in log if entry[0] == "start"]
    positions = [sql.index(f"{q};\n") for q in started]
    assert len(started) == 10 and positions == sorted(positions)


class FailingSpe:
    """An adapter needs no more than this."""

    name = "failing"
    status = "starting"

    def __init__(self):
        self.stopped = False

    def plan(self, run):
        return {"plan.txt": "nothing"}

    def deploy(self, run):
        raise RuntimeError("no worker")

    def stop(self):
        self.stopped = True


def test_a_failed_deploy_is_reported_and_the_engine_still_stops(tmp_path):
    spe = FailingSpe()
    engine = Engine(spe, make_run(Config(nes="monitor"), tmp_path)).start()
    assert engine.failed.wait(5) and not engine.ready.is_set()
    assert engine.status == "failed" and engine.error == "RuntimeError: no worker"
    assert (tmp_path / "plan.txt").read_text() == "nothing" and (tmp_path / "run.json").exists()
    engine.stop()
    assert spe.stopped
