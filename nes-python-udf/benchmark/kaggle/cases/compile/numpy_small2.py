# E174 compile-time case: a second small NumPy UDF, different from numpy_small.py.
import numpy as np


def f(x):
    a = np.linspace(0.0, float(x + 1), 8)
    return str(float(a.mean()))
