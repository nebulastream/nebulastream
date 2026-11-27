# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7], [8], [9]]
# Reductions and broadcasts with an empty axis: as NumPy, max and min without identity fail only if the reduced axes hold
# no elements ((3, 0) over axis 0 gives an empty array, (0, 3) over axis 0 fails).
import numpy as np


def f(seed):
    a = np.ones((3, 0), dtype=np.float32)
    b = np.ones((0, 4), dtype=np.float32)
    try:
        if seed == 0:
            return str(np.max(a, axis=0).shape)
        if seed == 1:
            return str(np.min(a, axis=0).shape)
        if seed == 2:
            return str(np.sum(a, axis=0).shape) + " " + str(np.sum(a, axis=1).tolist())
        if seed == 3:
            return str((a[:, :, None] - np.ones((3, 1, 4), dtype=np.float32)).shape)
        if seed == 4:
            x = np.ones((3, 4), dtype=np.float32)
            return str((x[:, None, :] - b[None, :, :]).shape) + " " + str(np.maximum(x[:, None, 0], b[None, :, 0]).shape)
        if seed == 5:
            return str(np.max(np.ones((3, 0)), axis=0).tolist()) + " " + str(np.argmax(np.ones((0, 3)), axis=0).shape)
        if seed == 7:
            return str(np.max(np.ones((0, 0)), axis=0).shape)
        if seed == 8:
            return str(np.min(np.ones((2, 0, 3)), axis=2).shape) + " " + str(np.max(np.ones((2, 0, 3)), axis=(0, 2)).shape)
        if seed == 9:
            return str(np.max(np.ones((2, 0, 3)), axis=1).shape)
        return str(np.mean(a, axis=0).shape)
    except ValueError as error:
        return "ValueError " + str(error)
    except IndexError as error:
        return "IndexError " + str(error)
