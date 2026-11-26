# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7]]
# numpy var and std: lengths below 8, up to 128 and above (the pairwise sum and its blocks), float32, float64 and int64,
# ddof, an axis, a strided view; the results as repr, so the rounding must match numpy's pairwise sum.
import numpy as np


def data(n, seed):
    return ((np.arange(n, dtype=np.int64) * (seed * 7919 + 13)) % 1009).astype(np.float64) / 37.0 - 11.0


def f(seed):
    out = []
    for n in (1, 5, 8, 9, 64, 127, 128, 129, 1000, 80000):
        x = data(n, seed)
        x32 = x.astype(np.float32)
        out.append(repr(float(x.var())))
        out.append(repr(float(x32.var())))
        out.append(repr(float(x32.std())))
        out.append(repr(float((x * 10).astype(np.int64).var())))
        if n > 1:
            out.append(repr(float(x.var(ddof=1))))
        out.append(repr(float(x32[::3].var())))
    m = data(600, seed).astype(np.float32).reshape(20, 30)
    out.append(str([repr(float(v)) for v in m.var(axis=0)]))
    out.append(str([repr(float(v)) for v in m.var(axis=1)]))
    return " ".join(out)
