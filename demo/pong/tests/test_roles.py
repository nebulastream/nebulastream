# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Each --nes x --nes-score combination starts the right queries, in pipe order, and configures the game (plan §4.9).
Uses a fake SDK, so no Docker is needed."""

import itertools
import json
import types

import pytest

import pong


class FakeQuery:
    def __init__(self, log, qid, sql, local=("Running",)):
        self.log, self.id, self.sql = log, qid, sql
        self.local = list(local)  # the local (worker) state that each wait() sees in turn; the last one stays

    def wait(self, until, timeout=None):
        self.log.append(("wait", self.id))
        state = self.local.pop(0) if len(self.local) > 1 else self.local[0]
        return types.SimpleNamespace(state="Running", local=[{"query_status": state}])

    def status(self):
        return types.SimpleNamespace(state="Running")


class FakeNES:
    def __init__(self, log, **kw):
        self.log = log
        self.kw = kw
        self.sources, self.sinks = [], []
        self._cluster = types.SimpleNamespace(sinks=[])

    def source(self, name, schema, type, *, parser=None, config=None):
        self.sources.append((name, schema, type, parser, config))

    def sink(self, name, type, schema, *, config=None):
        s = types.SimpleNamespace(name=name, type=type, schema=schema, config=config, parser_config={})
        self.sinks.append(s)
        self._cluster.sinks.append(s)
        return s

    def query(self, sql):
        q = FakeQuery(self.log, f"q{len([x for x in self.log if x[0] == 'start'])}", sql)
        self.log.append(("start", q.id, sql))
        return q

    def close(self):
        self.log.append(("close",))


def fake_sdk(log):
    sdk = types.SimpleNamespace()
    sdk.NES = types.SimpleNamespace(embedded=lambda **kw: FakeNES(log, **kw))
    return sdk


def started(role, score, locations=()):
    log = []
    cfg = pong.Config(nes=role, nes_score=score, nes_locations=locations)
    driver = pong.NesDriver(cfg, "tcp://host.docker.internal:27000", sdk=fake_sdk(log))
    driver._run()
    assert driver.ready.is_set(), driver.error
    return driver, log


EXPECTED = {
    "monitor": {"Q1a", "Q1b", "Q1c", "Q2", "Q2b", "Q3", "Q4"},
    "referee": {"Q1a", "Q1b", "Q1c", "Q2", "Q2b", "Q3", "Q4", "Q5"},
    "player": {"Q1a", "Q1b", "Q1c", "Q2", "Q2b", "Q3", "Q4", "Q6"},
    "both": {"Q1a", "Q1b", "Q1c", "Q2", "Q2b", "Q3", "Q4", "Q5", "Q6"},
}


@pytest.mark.parametrize("role, score", list(itertools.product(EXPECTED, pong.SCORE_MODES)))
def test_queries_per_role(role, score):
    driver, log = started(role, score)
    expected = EXPECTED[role] | ({"Q7"} if score == "read" else {"Q8"} if score == "count" else set())
    assert set(driver.handles) == expected
    sqls = {name: q.sql for name, q in driver.handles.items()}
    assert ("IMAGE_READ_7SEG" in sqls["Q1a"]) == (score == "read")
    assert sqls["Q1a"].endswith("INTO blobs_pipe") and "FROM blobs " in sqls["Q1b"] and sqls["Q1b"].endswith("INTO feat_pipe")
    assert sqls["Q2"].endswith("INTO hist_pipe")


def test_start_order_waits_for_producers():
    """Every query of a stage is Running before the next stage starts: Q1a -> Q1b -> Q1c, Q2 -> the rest."""
    driver, log = started("both", "count")
    order = [(e[0], e[1]) for e in log if e[0] in ("start", "wait")]
    ids = {q.id: name for name, q in driver.handles.items()}
    named = [(kind, ids[qid]) for kind, qid in order]
    assert named[:4] == [("start", "Q1a"), ("wait", "Q1a"), ("start", "Q1b"), ("wait", "Q1b")]
    assert {n for k, n in named[4:6]} == {"Q1c", "Q2"} and all(k == "start" for k, _ in named[4:6])
    assert {n for k, n in named[6:8]} == {"Q1c", "Q2"} and all(k == "wait" for k, _ in named[6:8])
    assert all(n not in ("Q1a", "Q1b", "Q1c", "Q2") for _, n in named[8:])


def test_waits_until_the_query_runs_on_its_worker():
    """The query's state says Running while its worker still compiles it (local state Started). The driver waits for
    the local state, because a pipe consumer receives data only from when its source started on."""
    log = []
    pong.wait_running(FakeQuery(log, "q0", "", local=["Started", "Started", "Running"]), timeout=5)
    assert log == [("wait", "q0")] * 3
    with pytest.raises(TimeoutError):
        pong.wait_running(FakeQuery(log, "q1", "", local=["Started"]), timeout=0.2)


def test_catalog():
    driver, _ = started("both", "off")
    nes = driver.nes
    (name, schema, typ, parser, config), *pipes = nes.sources
    assert (name, typ, parser) == ("video", "Video", {"TYPE": "NATIVE"})
    assert config["URL"] == "tcp://host.docker.internal:27000" and config["FORMAT"] == "nut" and config["PTS_TIME_BASE"] == "1/30"
    tcp = [s for s in nes.sinks if s.type == "TCP"]
    ports = {s.name: s.config["SOCKET_PORT"] for s in tcp}
    assert ports == {"features_out": 27100, "events_out": 27101, "stats_out": 27102, "score_out": 27103, "reaction_out": 27104, "cmd_award": 27200, "cmd_p2": 27201}
    assert all(s.parser_config == {"TYPE": "JSON"} and s.config["SOCKET_HOST"] == "host.docker.internal" for s in tcp)
    assert [p[0] for p in pipes] == ["blobs", "feat", "hist"]


@pytest.mark.parametrize("score", pong.SCORE_MODES)
def test_pipes_carry_native_tuples_with_matching_schemas(score):
    """A pipe hands its tuple buffers on as they are: the sink must not format them (NATIVE), and the source reads them
    with the sink's fields, in the sink's order."""
    driver, _ = started("both", score)
    nes = driver.nes
    sinks = {s.name: s for s in nes.sinks if s.type == "Pipe"}
    for name, schema, typ, parser, config in nes.sources[1:]:
        sink = sinks[f"{name}_pipe"]
        assert typ == "Pipe" and parser == {"TYPE": "NATIVE"} and sink.parser_config == {"TYPE": "NATIVE"}
        assert config == sink.config == {"PIPE_NAME": name}
        assert list(schema.items()) == list(sink.schema.items())


LOCATION_SETS = [subset for n in range(1, 4) for subset in itertools.combinations(pong.LOCATION_OBJECTS, n)]


@pytest.mark.parametrize("locations", LOCATION_SETS)
@pytest.mark.parametrize("score", ("off", "read"))
def test_located_objects_come_from_their_streams(locations, score):
    """--nes-locations: NES reads each hidden object from a TCP source with JSON instead of finding it in the video. Q1a
    looks only for the other objects, and Q1b joins the location streams in, so the features keep their schema."""
    driver, _ = started("both", score, locations)
    nes = driver.nes
    sources = {name: (schema, typ, parser, config) for name, schema, typ, parser, config in nes.sources}
    for obj in pong.LOCATION_OBJECTS:
        located = obj in locations
        assert (f"loc_{obj}" in sources) == located
        assert (f") AS {obj}" in driver.handles["Q1a"].sql) != located
        assert (f"FROM loc_{obj})" in driver.handles["Q1b"].sql) == located
        # The time stays the frame (the pipe hands Q1b's watermark on to Q2 and later); the key keeps seals unmatched.
        assert (f"ON seal = {obj}_seal TIME(frame, {obj}_t)" in driver.handles["Q1b"].sql) == located
    for obj in locations:
        schema, typ, parser, config = sources[f"loc_{obj}"]
        assert (typ, parser) == ("TCP", {"TYPE": "JSON"})
        assert config == {"SOCKET_HOST": "host.docker.internal", "SOCKET_PORT": 27000 + pong.PORT_OFFSETS[f"loc_{obj}"], "FLUSH_INTERVAL_MS": 0}
        # The lines that the script sends have exactly the source's fields.
        for line in pong.location_lines(TRUTH, obj, pong.Geometry()).splitlines():
            assert set(json.loads(line)) == set(schema)
    detected = [obj for obj in pong.LOCATION_OBJECTS if obj not in locations]
    blobs = sources["blobs"][0]
    assert list(blobs) == ["FRAME", *(obj.upper() for obj in detected), *(("S1", "S2") if score == "read" else ())]
    assert sources["feat"][0] == pong.NesQueries(pong.Config(nes_score=score)).feature_schema()
    q1b = driver.handles["Q1b"].sql
    assert q1b.startswith("SELECT " + ", ".join(name.lower() for name in sources["feat"][0]) + " FROM (SELECT frame")


def test_without_any_detection_ingest_reads_only_the_frame_ids():
    driver, _ = started("monitor", "off", pong.LOCATION_OBJECTS)
    assert driver.handles["Q1a"].sql == "SELECT PTS AS frame FROM video INTO blobs_pipe"


TRUTH = {"frame": 7, "ball_visible": False, "ball_x": 12.5, "ball_y": 30.0, "p1_y": 100.25, "p2_y": 200.0}


def test_q8_counts_from_frame_zero():
    """NES opens sliding windows at time 0 at the earliest, so Q8 shifts the time by its horizon and back; otherwise the
    first count would arrive only after the whole horizon."""
    q = pong.NesQueries(pong.Config(nes="both", nes_score="count"))
    h = q.Q8_HORIZON_S * q.fps
    sql = q.q8_score_count()
    assert f"frame + INT64({h}) AS t" in sql and f"SLIDING(t, SIZE {h} MS, ADVANCE BY {q.Q8_ADVANCE_FRAMES} MS)" in sql
    assert sql.startswith(f"SELECT end - UINT64({h}) AS frame") and sql.endswith("INTO score_out")


def test_file_url_has_no_stream_options():
    src = pong.NesQueries(pong.Config()).video_source("/workdir/video.nut")
    assert "FORMAT" not in src["config"] and "OPTIONS" not in src["config"]


@pytest.mark.parametrize("role, score, referee, p2_external, shows_nes_score", [
    ("off", "off", "internal", False, False),
    ("monitor", "count", "internal", False, False),  # the monitor never affects the game, not even its display
    ("referee", "off", "external", False, False),
    ("player", "count", "internal", True, True),
    ("both", "count", "external", True, True),
    ("both", "read", "external", True, False),
])
def test_game_configuration(role, score, referee, p2_external, shows_nes_score):
    cfg = pong.Config(nes=role, nes_score=score, viewer=False, clock="fast", p2="ai", quiet=True)
    app = pong.App(cfg, with_nes=role != "off", with_net=False)
    assert app.state.referee_mode == referee
    assert (app.state.p2.mode == "external") == p2_external
    assert app.role["display_nes_score"] == shows_nes_score


def test_nes_score_is_displayed_only_when_interactive():
    cfg = pong.Config(nes="both", nes_score="count", viewer=False, clock="fast", quiet=True, wait_nes=False)
    app = pong.App(cfg, with_nes=True, with_net=False)
    app.with_nes = False  # do not start a container
    app.start()
    app._on_nes_record("score", {"frame": 10, "score1": 3, "score2": 4}, 0)
    app.tick()
    assert app.nes_score_shown == (3, 4)
    img = app.renderer.img
    assert pong.read_seven_segment(img, cfg.geo.score_rect(1), 2, 84) == 3
    assert pong.read_seven_segment(img, cfg.geo.score_rect(2), 2, 84) == 4
    assert app.state.score1 == 0  # the truth stays the game's own
    app.close()


def test_nes_player_drives_p2_and_ignores_older_decisions():
    cfg = pong.Config(nes="player", viewer=False, clock="fast", quiet=True, wait_nes=False)
    app = pong.App(cfg, with_nes=True, with_net=False)
    app._on_nes_record("cmd_p2", {"ref_frame": 5, "action": 1}, 0)
    app._on_nes_record("cmd_p2", {"ref_frame": 4, "action": -1}, 0)  # out of order: ignored
    snap = app.inputs[2].snapshot()
    assert (snap.action, snap.seq, snap.source, snap.ref_frame) == (1, 5, "nes", 5)
    app.tick()
    assert app.state.p2.action == 1 and app.state.p2.source == "external" and app.state.p2.input_seq == 5


def test_award_from_nes_becomes_a_command():
    cfg = pong.Config(nes="referee", viewer=False, clock="fast", quiet=True, wait_nes=False)
    app = pong.App(cfg, with_nes=True, with_net=False)
    app._on_nes_record("cmd_award", {"ref_frame": 0, "player": 2}, 0)
    app.tick()
    assert app.state.score2 == 1
