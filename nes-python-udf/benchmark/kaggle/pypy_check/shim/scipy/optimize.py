# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

# Shortest augmenting path (as SciPy's rectangular_lsap.cpp), in plain Python lists.
import numpy as np
def linear_sum_assignment(cost, maximize=False):
    cost = np.asarray(cost, dtype=np.float64); transposed = cost.shape[1] < cost.shape[0]
    if transposed: cost = cost.T
    c = cost.tolist()
    if maximize: c = [[-v for v in r] for r in c]
    nr, nc = len(c), (len(c[0]) if c else 0); inf = float("inf")
    u = [0.0]*nr; v = [0.0]*nc; path = [-1]*nc; col4row = [-1]*nr; row4col = [-1]*nc
    for cur in range(nr):
        SR = [False]*nr; SC = [False]*nc; shortest = [inf]*nc; remaining = [nc-k-1 for k in range(nc)]; num = nc
        minval = 0.0; i = cur; sink = -1
        while sink == -1:
            index = -1; lowest = inf; SR[i] = True; row = c[i]; ui = u[i]
            for it in range(num):
                j = remaining[it]; r = minval + row[j] - ui - v[j]
                if r < shortest[j]: path[j] = i; shortest[j] = r
                if shortest[j] < lowest or (shortest[j] == lowest and row4col[j] == -1): lowest = shortest[j]; index = it
            minval = lowest
            if minval == inf: raise ValueError("cost matrix is infeasible")
            j = remaining[index]
            if row4col[j] == -1: sink = j
            else: i = row4col[j]
            SC[j] = True; num -= 1; remaining[index] = remaining[num]
        u[cur] += minval
        for i in range(nr):
            if SR[i] and i != cur: u[i] += minval - shortest[col4row[i]]
        for j in range(nc):
            if SC[j]: v[j] -= minval - shortest[j]
        j = sink
        while True:
            i = path[j]; row4col[j] = i; col4row[i], j = j, col4row[i]
            if i == cur: break
    if transposed:
        order = sorted(range(nr), key=lambda k: col4row[k])
        return np.array([col4row[k] for k in order], dtype=np.int64), np.array(order, dtype=np.int64)
    return np.arange(nr), np.array(col4row, dtype=np.int64)
