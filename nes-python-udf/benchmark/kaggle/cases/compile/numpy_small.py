# E172 compile-time case: a small NumPy UDF.
import numpy as np


def f(x):
    a = np.arange(x + 3).astype(np.float32) * np.float32(2.0)
    return str(float(a.sum()))
