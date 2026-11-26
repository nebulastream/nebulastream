# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6]]
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# The numpy operations of the vision_segformer port post (lib/torch_interpolate.py, bilinear, then argmax and bincount)
# on logits [1, 150, 128, 128] float32 to 240x320, one per input value (for bench timing):
# 0 gather along the last axis (x[:, :, :, index], 128 -> 320), 1 the broadcast multiply-add of that gather,
# 2 gather along axis 2 (rows[:, :, index, :], 128 -> 240), 3 argmax over the classes (axis 0 of [150, 240, 320]),
# 4 bincount, 5 the whole interpolate, 6 nothing (the fixed cost of a call).
# 2026-11-26 (codon_diff runner, one op per file, 5 rows; Codon minus op 6's 180 ms per row; CPython numpy in ms):
#   op 0: Codon 222, CPython 19 | op 1: 504, 54 | op 2: 378, 14 | op 3: 60, 123 | op 4: 0, 0.2 | op 5: 1366, 206.
#   The gathers (advanced indexing on 4-D float32 arrays) are 12 to 27 times slower in Codon; the argmax is 2 times faster.
#   Op 6 (return "0") takes 180 ms per row in Codon: the module holds about 80 MB of global arrays.
import numpy as np

from torch_interpolate import BILINEAR, interpolate

LOGITS = (np.arange(150 * 128 * 128, dtype=np.int64) % 1013).astype(np.float32).reshape(1, 150, 128, 128)
ROWS = (np.arange(150 * 128 * 320, dtype=np.int64) % 1013).astype(np.float32).reshape(1, 150, 128, 320)
SCORES = (np.arange(150 * 240 * 320, dtype=np.int64) % 1013).astype(np.float32).reshape(150, 240, 320)
X_INDEX = np.minimum(np.arange(320, dtype=np.int64) * 128 // 320, 127)
Y_INDEX = np.minimum(np.arange(240, dtype=np.int64) * 128 // 240, 127)
X_WEIGHTS = np.full(320, 0.5, dtype=np.float32)
CLASS_MAP = np.arange(240 * 320, dtype=np.int64) % 150


def f(op):
    if op == 0:
        return str(float(LOGITS[:, :, :, X_INDEX].sum()))
    if op == 1:
        rows = LOGITS[:, :, :, X_INDEX] * X_WEIGHTS
        rows += LOGITS[:, :, :, X_INDEX] * X_WEIGHTS
        return str(float(rows.sum()))
    if op == 2:
        return str(float(ROWS[:, :, Y_INDEX, :].sum()))
    if op == 3:
        return str(int(SCORES.argmax(axis=0).sum()))
    if op == 4:
        return str(int(np.bincount(CLASS_MAP, minlength=150).sum()))
    if op == 5:
        return str(float(interpolate(LOGITS, 240, 320, BILINEAR)[0, 0, 0, 0]))
    return "0"
