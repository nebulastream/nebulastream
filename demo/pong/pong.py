# /// script
# requires-python = ">=3.11"
# dependencies = ["numpy", "av", "pygame-ce", "nebulastream==0.1.0.dev1"]
#
# [[tool.uv.index]]
# name = "testpypi"
# url = "https://test.pypi.org/simple/"
# explicit = true
#
# [tool.uv.sources]
# nebulastream = { index = "testpypi" }
# ///

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


"""Pong as a workload of the benchmark suite: a game that a stream processing engine watches, referees and plays from
its video. Run it with `uv run pong.py` (see app.py or --help for the subcommands).

    pong.py        this entry point
    streams.py     the contract: what the engine is told about a run, and the streams it reads and writes
    game.py        the game: simulation, controllers, referee, commands, rendering; knows no engine
    evaluation.py  the engine's output against the game's truth
    app.py         runs it all: the game loop, the TCP streams, the engine, the viewer, recording, replay, the CLI
    spe/nes.py     what NebulaStream runs for Pong: its sources, sinks and SQL queries

The parts that every workload shares are in ../harness, the engine adapters in ../spes.
"""

import sys
from pathlib import Path

# This file has its package's name. With demo/ first on the path instead of this directory, `import pong` finds the
# package, and the harness and the engine adapters next to it.
sys.path[0] = str(Path(__file__).resolve().parents[1])

from pong.app import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
