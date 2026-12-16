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
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import importlib, tuplex
fns = importlib.import_module(sys.argv[1])
log = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'probe.log'), 'w'); saved = os.dup(1); os.dup2(log.fileno(), 1); os.dup2(log.fileno(), 2)
ctx = tuplex.Context(conf={"executorCount": 0, "driverMemory": "1G", "webui.enable": False})
rows = ([(None, 'a::b::c'), (None, 'x::y')] if sys.argv[1] == 'annotations' else [(None, 'the cat of x'), (None, 'a dog  ran')]) * 100
ds = ctx.parallelize(rows).map(getattr(fns, sys.argv[2]))
out = ds.collect()
os.write(saved, f"{sys.argv[1]}.{sys.argv[2]}: Tuplex {out[:2]} n={len(out)} exc={ds.exception_counts}, CPython {[getattr(fns, sys.argv[2])(*r) for r in rows[:2]]}\n".encode())
