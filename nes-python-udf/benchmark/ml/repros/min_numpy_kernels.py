# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [2], [7], [-3]]
# The numpy kernels of Codon's runtime that NES provides through plugins: ufuncs on plain float32 and float64 arrays
# (cnp_*), complex64 math, sorting with NaN, BLAS (np.dot, matmul, gram matrices) and np.abs of complex arrays.
# Run with the CPython of the ML suite (it has numpy):
#     codon_diff.py --reference-python "$ML_PYTHON" nes-python-udf/benchmark/ml/repros/min_numpy_kernels.py
import numpy as np


# 12 significant digits for float64, 6 for float32: libm and numpy's own SIMD code (exp, log, tanh of float32, abs of
# complex) can differ in the last bit. (Codon has no format() builtin and no nested format spec as in f"{v:.{n}g}".)
def show(a):
    return ",".join(f"{float(v):.12g}" for v in a.ravel())


def show32(a):
    return ",".join(f"{float(v):.6g}" for v in a.ravel())


def udf(k):
    x64 = np.linspace(0.1, 2.0 + k, 7)
    x32 = x64.astype(np.float32)
    parts = []
    parts.append(show(np.exp(x64)))
    parts.append(show(np.log(x64)))
    parts.append(show(np.sin(x64)))
    parts.append(show(np.tanh(x64)))
    parts.append(show(np.log10(x64)))
    parts.append(show(np.arctan2(x64, x64[::-1])))
    parts.append(show(np.hypot(x64, x64[::-1])))
    parts.append(show32(np.exp(x32)))
    parts.append(show32(np.log(x32)))
    parts.append(show32(np.expm1(x32)))
    # Strided input: every second element.
    parts.append(show(np.exp(x64[::2])))
    m = np.arange(12, dtype=np.float64).reshape(3, 4) * (0.5 + k)
    v = np.arange(4, dtype=np.float64) - 1.5
    parts.append(show(np.dot(m, v)))
    parts.append(show(m @ m.T))
    parts.append(show(m.T @ m))
    parts.append(repr(float(np.dot(v, v))))
    m32 = m.astype(np.float32)
    parts.append(show32(m32 @ m32.T))
    c = (x64 + 1j * (x64[::-1] - 1.0)).astype(np.complex128)
    parts.append(show(np.abs(c, dtype=np.float64)))
    parts.append(show32(np.abs(c.astype(np.complex64))))
    parts.append(show(np.abs(c)))
    s = np.array([3.0, float("nan"), -1.0, 2.5, float(k), 0.0])
    parts.append(show(np.sort(s)))
    parts.append(show(np.sort(np.array([5, -2, k, 9, 0], dtype=np.int64)).astype(np.float64)))
    return "|".join(parts)
