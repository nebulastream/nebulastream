# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 2000
# codon-fuzz-inputs: [[0], [1], [2], [3], [7], [-5]]
# scipy.optimize.linear_sum_assignment of the SciPy shim against SciPy: square and rectangular (both ways) matrices, small
# integer costs (many ties, so the tie rules must match), float costs, inf entries, maximize.
import numpy as np
from scipy.optimize import linear_sum_assignment


def next_value(state):
    """A 31-bit LCG: products stay below 2**62, so Codon's int64 and CPython agree."""
    state[0] = (state[0] * 1103515245 + 12345) % 2147483648
    return state[0] >> 4


def matrix(seed):
    state = [abs(seed) % 2147483648]
    next_value(state)
    rows = next_value(state) % 9
    cols = next_value(state) % 9
    kind = next_value(state) % 3
    values = []
    for _ in range(rows * cols):
        if kind == 0:
            values.append(float(next_value(state) % 4))
        elif kind == 1:
            values.append((next_value(state) % 100000) / 997.0)
        else:
            values.append(float("inf") if next_value(state) % 5 == 0 else float(next_value(state) % 10))
    return np.array(values, dtype=np.float64).reshape((rows, cols)), kind


def f(seed):
    c, kind = matrix(seed)
    maximize = seed % 2 == 1 and kind != 2
    try:
        rows, cols = linear_sum_assignment(c, maximize=maximize)
    except ValueError as error:
        return "error " + str(error)
    total = 0.0
    for k in range(len(rows)):
        total += float(c[int(rows[k]), int(cols[k])])
    return f"{c.shape[0]}x{c.shape[1]} {[int(r) for r in rows]} {[int(k) for k in cols]} {total:.6f}"
