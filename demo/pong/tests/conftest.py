# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The tests import the pong package and the harness from demo/. Run them from the repository root with
`uv run --no-project --with pytest --with numpy --with av python -m pytest demo/pong/tests`."""

import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # demo/

from pong.game import Ball, GameState, initial_state, Phase  # noqa: E402
from pong.streams import Geometry  # noqa: E402


@pytest.fixture
def geo() -> Geometry:
    return Geometry()


@pytest.fixture
def rng() -> random.Random:
    return random.Random(1)


def playing_state(geo: Geometry, x: float, y: float, vx: float, vy: float, *, p1: float | None = None, p2: float | None = None,
                  referee: str = "internal") -> GameState:
    s = initial_state(geo, random.Random(0), referee=referee)
    s.phase = Phase.PLAYING
    s.serve_at = None
    s.ball = Ball(x, y, vx, vy, True)
    s.p1.y = geo.center_y if p1 is None else p1
    s.p2.y = geo.center_y if p2 is None else p2
    return s
