# E172 compile-time case: the small NumPy UDF and SciPy's assignment solver.
import numpy as np
from scipy.optimize import linear_sum_assignment


def f(x):
    a = np.arange(x + 4).astype(np.float32).reshape(2, -1) * np.float32(2.0)
    rows, cols = linear_sum_assignment(a)
    return str(float(a.sum())) + str(int(cols.sum()))
