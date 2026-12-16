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
import os, sys, json, importlib.util
sys.path.insert(0, os.path.dirname(__file__))
import probes, tuplex
log = open(os.path.join(os.path.dirname(__file__), 'probe.log'), 'w')
saved = os.dup(1); os.dup2(log.fileno(), 1); os.dup2(log.fileno(), 2)
ctx = tuplex.Context(conf={"executorCount": 0, "driverMemory": "1G", "webui.enable": False})
strs = [('ab-cd e',), ('the quick-brown 123456 fox',), ('a::b::c',), ('zz-12-03',)] * 50
floats = [(1.5,), (2.0,), (100.0,)] * 50
for name in sys.argv[1:]:
    f = getattr(probes, name)
    rows = floats if name in ('p_random_gauss', 'p_float_div', 'p_math_log10') else strs
    pos = os.lseek(log.fileno(), 0, os.SEEK_CUR)
    try:
        if name == 'p_self_none':
            ds = ctx.parallelize([(None, r[0]) for r in rows]).map(f).resolve(IndexError, lambda self, s: 'RES')
        elif name == 'p_resolve_target':
            ds = ctx.parallelize([r[0] for r in rows]).map(f).resolve(Exception, lambda s: 'RES')
        else:
            ds = ctx.parallelize([r[0] for r in rows]).map(f)
        out = ds.collect()
        err = None
    except Exception as e:
        out, err = [], repr(e)[:100]
    log.flush()
    text = open(log.name).read()[pos:]
    fb = 'fallback' in text or 'could not parse' in text
    msgs = [l.split('] ',3)[-1][:110] for l in text.splitlines() if '[error]' in l or 'fallback' in l][:2]
    exp = []
    for r in rows:
        try: exp.append(f(None, r[0]) if name == 'p_self_none' else f(r[0]))
        except Exception: exp.append('RES') if name in ('p_self_none', 'p_resolve_target') else None
    os.write(saved, (f"{name:28s} {'FALLBACK' if fb else 'compiled'} equal={out==exp if name!='p_random_gauss' else len(out)==len(exp)} exc={ds.exception_counts if err is None else err} {msgs}\n").encode())
