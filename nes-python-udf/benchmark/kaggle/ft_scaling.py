# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""How steps 3-5 scale with the threads of one free-threaded CPython: each thread runs one window of the recording (kaggle_m4.run_video).
A line per thread count with the seconds until all are done and the CPU seconds per window. Without waiting between the threads, the
seconds stay the same. Usage: python3.14t ft_scaling.py THREADS[,THREADS...] [counters] [numpy]   (counters: with kaggle_tracking.PROFILING, numpy:
with the functions of kaggle_numpy)"""

import base64
import json
import os
import resource
import sys
import threading
import time

here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "udfs"))
import kaggle_tracking  # noqa: E402

kaggle_tracking.PROFILING = "counters" in sys.argv[2:]
sys.path.insert(0, os.path.join(here, "cases"))
if "numpy" in sys.argv[2:]: import kaggle_numpy  # noqa: E402
import window_replay  # noqa: E402

line = json.loads(open(os.path.join(here, "cases/generated/window_replay_inputs.jsonl")).readline())
data = base64.b64decode(line[0]["b64"])


def cpu():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


for count in (int(c) for c in sys.argv[1].split(",")):
    results = []
    threads = [threading.Thread(target=lambda: results.append(window_replay.f(data))) for _ in range(count)]
    before, start = cpu(), time.time()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    seconds = time.time() - start
    print(f"gil {sys._is_gil_enabled()} counters {kaggle_tracking.PROFILING} threads {count}: {seconds:.1f} s, {(cpu() - before) / count:.1f} CPU s per "
          f"window, {set(results)}", flush=True)
