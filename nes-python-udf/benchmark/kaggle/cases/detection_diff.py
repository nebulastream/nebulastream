# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 600
# codon-fuzz-inputs: [[0], [1], [2], [3], [7], [-5]]
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
# The detection UDFs of milestone M2 (udfs/kaggle_detection.py) in Codon against CPython; check_detection.py checks the
# CPython side against TensorFlow. Clusters of overlapping boxes (soft-NMS decays scores often), score ties, corners in
# the other order; stage2_hw and map_size of stage 1, the bicubic resize, the box decoding of det2 and the helmets of
# stage 2.
import numpy as np

import kaggle_detection as kd


def next_value(state):
    """A 31-bit LCG: products stay below 2**62, so Codon's int64 and CPython agree."""
    state[0] = (state[0] * 1103515245 + 12345) % 2147483648
    return state[0] >> 4


def uniform(state, low: float, high: float) -> float:
    return low + (high - low) * float(next_value(state) % 1000000) / 1000000.0


def detections(seed):
    state = [abs(seed) % 2147483648]
    next_value(state)
    n = next_value(state) % 300
    clusters = 1 + n // 8
    centers = [(uniform(state, 0.0, 600.0), uniform(state, 0.0, 1100.0)) for _ in range(clusters)]
    boxes = np.zeros((n, 4), dtype=np.float32)
    scores = np.zeros(n, dtype=np.float32)
    swap = seed % 3 == 0
    for k in range(n):
        cy, cx = centers[next_value(state) % clusters]
        top = cy + uniform(state, -6.0, 6.0)
        left = cx + uniform(state, -6.0, 6.0)
        bottom = top + uniform(state, 5.0, 40.0)
        right = left + uniform(state, 5.0, 40.0)
        boxes[k, 0] = np.float32(bottom if swap else top)
        boxes[k, 1] = np.float32(left)
        boxes[k, 2] = np.float32(top if swap else bottom)
        boxes[k, 3] = np.float32(right)
        score = uniform(state, 0.0, 1.0)
        scores[k] = np.float32(float(int(score * 8.0)) / 8.0 if seed % 4 == 0 else score)
    return boxes, scores


def describe(values):
    return " ".join(f"{float(v):.9g}" for v in values)


def f(seed):
    boxes, scores = detections(seed)
    out = []
    threshold = 0.10 if seed % 2 == 0 else 0.08
    nms_boxes, nms_scores = kd.soft_nms(boxes, scores, threshold, 30 if seed % 5 else 300)
    out.append(f"nms {nms_boxes.shape[0]}: {describe(nms_boxes.reshape(-1))} | {describe(nms_scores)}")
    if seed % 3 != 0:  # with swapped corners the helmet size is NaN, and int(NaN) raises in CPython only
        out.append(f"hw {describe(np.frombuffer(kd.stage2_hw(boxes.tobytes(), scores.tobytes()), dtype=np.int32))}")
        out.append(f"size {describe(np.frombuffer(kd.map_size(boxes.tobytes(), scores.tobytes()), dtype=np.float32))}")
    hw = np.zeros(2, dtype=np.int32)
    hw[0] = 64
    hw[1] = 128
    offsets = np.zeros((32 * 64, 4), dtype=np.float32)
    centers = np.zeros(32 * 64, dtype=np.float32)
    state = [abs(seed) % 2147483648 + 17]
    for k in range(32 * 64):
        for c in range(4):
            offsets[k, c] = np.float32(uniform(state, 0.0, 30.0))
        centers[k] = np.float32(uniform(state, 0.0, 0.2))
    decoded, _ = kd.decode_boxes(offsets.tobytes(), centers.tobytes(), hw.tobytes())
    out.append(f"decode {describe(decoded[seed % (32 * 64)])}")
    helmets = np.frombuffer(kd.stage2_boxes(offsets.tobytes(), centers.tobytes(), hw.tobytes()), dtype=np.float32)
    out.append(f"helmets {len(helmets) // 5}: {describe(helmets)}")
    if seed % 50 == 0:  # the bicubic resize of stage 2, on a generated frame (slow in CPython)
        frame = np.zeros(720 * 1280 * 3, dtype=np.uint8)
        for k in range(0, 720 * 1280 * 3, 7):
            frame[k] = np.uint8(next_value(state) % 256)
        size = np.zeros(2, dtype=np.int32)
        size[0] = 64 * (1 + abs(seed) % 4)
        size[1] = 64 * (2 + abs(seed) % 5)
        resized = np.frombuffer(kd.resize_bicubic(frame.tobytes(), size.tobytes()), dtype=np.float32)
        total = 0.0
        for k in range(len(resized)):
            total += float(resized[k]) * float(k % 13 + 1)
        out.append(f"resize {size[0]}x{size[1]} {total!r} {describe(resized[0:8])} {describe(resized[len(resized) - 8:])}")
    return "\n".join(out)
