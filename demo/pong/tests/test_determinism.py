# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""AI vs. AI with a fixed seed and FastClock gives the same truth stream every time."""

from pong.app import App, Config


def run(seed: int, seconds: float = 60.0) -> App:
    cfg = Config(viewer=False, clock="fast", duration=seconds, seed=seed, p1="ai", p2="ai", quiet=True)
    app = App(cfg, with_nes=False, with_net=False)
    app.run()
    return app


def test_same_seed_same_truth():
    a, b = run(7), run(7)
    assert a.truth_hash.hexdigest() == b.truth_hash.hexdigest()
    assert a.state.frame == 1800


def test_different_seed_different_truth():
    assert run(7, 10).truth_hash.hexdigest() != run(8, 10).truth_hash.hexdigest()


def test_ai_vs_ai_scores_and_rallies():
    app = run(11, 300)
    goals = len(app.eval.truth_goals)
    assert 5 <= goals <= 40, goals  # the default AI misses now and then (aim error > the paddle's reach)
    assert app.state.score1 + app.state.score2 == goals
