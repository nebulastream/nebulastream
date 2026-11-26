# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15], [16], [17], [18]]
# numpy advanced indexing with one 1-D integer index array and slices on the other axes (the fast path of the Codon
# fork's _getset_advanced): index axis first, middle, last; negative indices; slices with start, stop and negative step;
# a transposed (non-contiguous) source; float32 and uint8; an empty index; an index out of bounds; and, for comparison,
# cases outside the fast path (a 2-D index array, newaxis, a list index, int indices next to or apart from the array:
# numpy counts an int as an advanced index, so int, slice, array puts the index dimensions first).
import numpy as np

A = np.arange(24, dtype=np.int64).reshape(2, 3, 4)
B = (np.arange(60, dtype=np.float64) / 7.0).astype(np.float32).reshape(3, 4, 5)  # not / np.float32(7): min_float32_scalar_global_crash.py
C = (np.arange(60, dtype=np.int64) * 37 % 256).astype(np.uint8).reshape(4, 5, 3)


def show(x):
    return str(x.shape) + " " + str(x.ravel().tolist())


def f(op):
    if op == 0:
        return show(A[:, [2, 0, 2], :])
    if op == 1:
        return show(A[:, :, [3, -1, 0]])
    if op == 2:
        return show(A[[1, 0]])
    if op == 3:
        return show(A.transpose(2, 0, 1)[:, [1, 0], ::2])
    if op == 4:
        return show(A[:, ::-1, np.array([1, 2])])
    if op == 5:
        return show(A[1:, np.array([0, 2]), 1:3])
    if op == 6:
        return show(B[:, :, np.array([4, 0, 4])])
    if op == 7:
        # as int64: str() of a uint8 tolist() gives UInt[8](37) in Codon, not 37 (a separate gap)
        return show(C[:, np.array([0, 4, 1]), :].astype(np.int64))
    if op == 8:
        return show(A[:, np.zeros(0, dtype=np.int64), :])
    if op == 9:
        try:
            return show(A[:, np.array([0, 3]), :])
        except IndexError as e:
            return "IndexError " + str(e)
    if op == 10:
        return show(A[:, np.array([[0, 1], [2, 0]]), :])
    if op == 11:
        return show(A[None, :, [0, 2]])
    if op == 12:
        return show(A[1, :, [0, 3]])
    if op == 13:
        return show(np.arange(10)[[3, 3, 9, -10]])
    if op == 14:
        return show(A[..., [1]])
    if op == 15:
        return show(A.transpose(1, 2, 0)[np.array([2, 1]), :, :])
    if op == 16:
        return show(A[:, 1, [0, 2]])
    if op == 17:
        return show(A[[0, 1], :, 1])
    return show(A[[1, 0], None, [2, 3]])
