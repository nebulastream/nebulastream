# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

"""Time of helmets7 and of steps 3-5 for one window (cases/window_replay.py) in one Python, to compare interpreters (E157). Run it in
benchmark/kaggle. PyPy has no SciPy: PYTHONPATH=pypy_check/shim gives linear_sum_assignment in plain Python."""

import sys,json,base64,time
sys.path[:0]=['udfs','cases']
import numpy as np, kaggle_m4 as m, window_replay
line=json.loads(open('cases/generated/window_replay_inputs.jsonl').readline()); data=base64.b64decode(line[0]['b64'])
r=np.random.default_rng(1); h,w=1600,2880; n=(h//2)*(w//2); sc=r.random(n).astype(np.float32)*0.05; hot=r.integers(0,n,150); sc[hot]=r.random(150)
off=(r.random((n,4))*25).astype(np.float32).tobytes(); sc=sc.tobytes(); hw=np.array([h,w],np.int32).tobytes()
t=[]
for _ in range(30): a=time.time(); m.helmets7(off,sc,hw); t.append(time.time()-a)
print(sys.implementation.name, 'helmets7 first %.1f ms, median of the last 10 %.1f ms'%(t[0]*1e3, sorted(t[-10:])[5]*1e3), flush=True)
for k in range(2): a=time.time(); out=window_replay.f(data); print('  window',k,out,'%.1f s'%(time.time()-a), flush=True)
