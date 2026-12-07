# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The script with a real NES image: 60 s of AI vs. AI, NES as the monitor, then eval (plan §8, Integration).

Needs Docker, the `nebulastream` SDK and a NES image with the Pong plugins: set PONG_NES_IMAGE (e.g. nebulastream/pong:dev).
"""

import os
import shutil
from pathlib import Path

import pytest

from pong.app import App, Config
from pong.evaluation import Evaluator, load_run

IMAGE = os.environ.get("PONG_NES_IMAGE")
pytestmark = pytest.mark.skipif(not IMAGE or shutil.which("docker") is None, reason="set PONG_NES_IMAGE and have Docker to run")


def demo(tmp_path: Path, role: str, score: str, seconds: float) -> dict:
    pytest.importorskip("nebulastream")
    run = Path.home() / ".cache" / "pong-nes" / "test-run"
    shutil.rmtree(run, ignore_errors=True)
    cfg = Config(nes=role, nes_score=score, image=IMAGE, viewer=False, duration=seconds, p1="ai", p2="ai", record=run, quiet=True,
                      port_base=int(os.environ.get("PONG_PORT_BASE", "17000")))
    App(cfg, with_nes=True, with_net=True).run()
    ev = Evaluator(cfg.geo)
    load_run(run, ev)
    return ev.summary(settle_frames=60)


def test_monitor_60s(tmp_path):
    s = demo(tmp_path, "monitor", "read", 60)
    assert s["positions"]["ball"]["n"] > 1000
    assert s["positions"]["ball"]["p99"] < 2.0
    assert s["positions"]["p1"]["p99"] < 2.0 and s["positions"]["p2"]["p99"] < 2.0
    if s["goals"]["truth"]:
        assert s["goals"]["recall"] == 1.0 and s["goals"]["precision"] == 1.0
        assert s["goals"]["delay_frames"]["max"] <= 3
