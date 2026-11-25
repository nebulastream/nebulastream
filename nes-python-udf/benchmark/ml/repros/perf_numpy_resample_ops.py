# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5]]
# The numpy operations of lib/pil_resample.py on a 480x640x3 int64 image, one per input value (for bench timing):
# 0 fancy index + broadcast multiply-add, 1 fancy index alone, 2 broadcast multiply alone, 3 contiguous add, 4 shift + clip,
# 5 astype.
import numpy as np

IMAGE = np.arange(480 * 640 * 3, dtype=np.int64).reshape(480, 640, 3) % 256
INDEX = np.minimum(np.arange(224, dtype=np.int64) * 640 // 224, 639)
WEIGHTS = np.arange(224, dtype=np.int64)
ACC = np.zeros((480, 224, 3), dtype=np.int64)


def f(op):
    if op == 0:
        acc = ACC.copy()
        acc += IMAGE[:, INDEX, :] * WEIGHTS[None, :, None]
        return str(int(acc.sum()))
    if op == 1:
        return str(int(IMAGE[:, INDEX, :].sum()))
    if op == 2:
        part = IMAGE[:, :224, :]
        return str(int((part * WEIGHTS[None, :, None]).sum()))
    if op == 3:
        return str(int((ACC + ACC).sum()))
    if op == 4:
        return str(int(np.clip(IMAGE >> 2, 0, 255).sum()))
    return str(int(IMAGE.astype(np.uint8).sum()))
