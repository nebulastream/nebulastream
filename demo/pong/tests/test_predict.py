# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import random

import pytest

import pong


def brute_force(x, y, vx, vy, x_target, y_min, y_max, dt=1e-4):
    while (x_target - x) * (1 if vx > 0 else -1) > 0:
        step = min(dt, abs((x_target - x) / vx))
        x += vx * step
        y += vy * step
        if y < y_min:
            y, vy = 2 * y_min - y, -vy
        elif y > y_max:
            y, vy = 2 * y_max - y, -vy
    return y


def test_moving_away_is_none():
    assert pong.predict_intercept(300, 200, -100, 50, 600, 45, 475) is None
    assert pong.predict_intercept(300, 200, 100, 50, 40, 45, 475) is None
    assert pong.predict_intercept(300, 200, 0, 50, 600, 45, 475) is None


def test_straight_line():
    assert pong.predict_intercept(100, 200, 100, 0, 600, 45, 475) == pytest.approx(200)


@pytest.mark.parametrize("seed", range(40))
def test_matches_brute_force_with_reflections(seed):
    r = random.Random(seed)
    y_min, y_max = 45.0, 475.0
    x, y = r.uniform(50, 590), r.uniform(y_min, y_max)
    speed = r.uniform(300, 900)
    vx = r.choice((-1, 1)) * speed * r.uniform(0.3, 1.0)
    vy = r.uniform(-1, 1) * speed * 2
    target = 600.0 if vx > 0 else 40.0
    got = pong.predict_intercept(x, y, vx, vy, target, y_min, y_max)
    assert got == pytest.approx(brute_force(x, y, vx, vy, target, y_min, y_max), abs=0.5)
    assert y_min <= got <= y_max


def test_reflect_equivalence_used_by_q6():
    """Q6 computes the target with REFLECT(value, lo, hi) = lo + tri((value - lo) mod 2(hi - lo)). With velocities in
    px/frame the unfolded value is y + vy * (face - x) / vx."""
    def reflect(v, lo, hi):
        h = hi - lo
        m = (v - lo) % (2 * h)
        return lo + (m if m <= h else 2 * h - m)

    for seed in range(20):
        r = random.Random(seed)
        x, y, vx, vy = r.uniform(100, 500), r.uniform(45, 475), r.uniform(5, 30), r.uniform(-30, 30)
        assert reflect(y + vy * (600 - x) / vx, 45, 475) == pytest.approx(pong.predict_intercept(x, y, vx, vy, 600, 45, 475))
