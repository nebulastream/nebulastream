# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Clocks that pace a workload's ticks: in real time (live), or as fast as possible (test data)."""

from __future__ import annotations

import time




def now_us() -> int:
    return time.time_ns() // 1000


class RealClock:
    """Paces ticks with perf_counter (next_tick += period). When it falls behind, it renders every frame anyway and
    counts late_ticks."""

    def __init__(self, fps: int):
        self.period = 1.0 / fps
        self.next_tick: float | None = None
        self.late_ticks = 0

    def now_us(self) -> int:
        return now_us()

    def wait_next_tick(self) -> int:
        t = time.perf_counter()
        if self.next_tick is None:
            self.next_tick = t
        delay = self.next_tick - t
        if delay > 0:
            time.sleep(delay)
        elif delay < -self.period:
            self.late_ticks += 1
        self.next_tick += self.period
        return now_us()


class FastClock:
    """Does not sleep; ts_us = start + frame * dt. Generates test data as fast as possible."""

    def __init__(self, fps: int, start_us: int = 0):
        self.dt_us = 1_000_000 / fps
        self.start_us = start_us
        self.ticks = 0
        self.late_ticks = 0

    def now_us(self) -> int:
        return self.start_us + int(self.ticks * self.dt_us)

    def wait_next_tick(self) -> int:
        ts = self.now_us()
        self.ticks += 1
        return ts
