# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5]]
# A fused numpy expression with operands of shapes (2, 0), (2, 1) and (1, 0): the broadcast shape is (2, 0). The fusion
# pass of Codon broadcast a dimension of 1 with one of 0 to 1 (an IoU matrix against no boxes, Tracker.py of the Kaggle
# pipeline).
import numpy as np


def full(boxes_0, boxes_1):
    b0 = boxes_0[:, None, :]
    b1 = boxes_1[None, :, :]
    tops = np.maximum(b0[:, :, 0], b1[:, :, 0])
    lefts = np.maximum(b0[:, :, 1], b1[:, :, 1])
    bottoms = np.minimum(b0[:, :, 2], b1[:, :, 2])
    rights = np.minimum(b0[:, :, 3], b1[:, :, 3])
    intersection = np.maximum(bottoms - tops, 0) * np.maximum(rights - lefts, 0)
    area_0 = (b0[:, :, 2] - b0[:, :, 0]) * (b0[:, :, 3] - b0[:, :, 1])
    area_1 = (b1[:, :, 2] - b1[:, :, 0]) * (b1[:, :, 3] - b1[:, :, 1])
    union = area_0 + area_1 - intersection
    return intersection / (union + 1e-7)


def tops_only(boxes_0, boxes_1):
    b0 = boxes_0[:, None, :]
    b1 = boxes_1[None, :, :]
    return np.maximum(b0[:, :, 0], b1[:, :, 0])


def inter_only(boxes_0, boxes_1):
    b0 = boxes_0[:, None, :]
    b1 = boxes_1[None, :, :]
    tops = np.maximum(b0[:, :, 0], b1[:, :, 0])
    bottoms = np.minimum(b0[:, :, 2], b1[:, :, 2])
    return np.maximum(bottoms - tops, 0)


def areas(boxes_0, boxes_1):
    b0 = boxes_0[:, None, :]
    b1 = boxes_1[None, :, :]
    area_0 = (b0[:, :, 2] - b0[:, :, 0]) * (b0[:, :, 3] - b0[:, :, 1])
    area_1 = (b1[:, :, 2] - b1[:, :, 0]) * (b1[:, :, 3] - b1[:, :, 1])
    return area_0 + area_1


def area1(boxes_0, boxes_1):
    b1 = boxes_1[None, :, :]
    return (b1[:, :, 2] - b1[:, :, 0]) * (b1[:, :, 3] - b1[:, :, 1])


def f(seed):
    a = np.ones((2, 4), dtype=np.float32)
    b = np.ones((0, 4), dtype=np.float32)
    if seed == 0:
        return str(full(a, b).shape)
    if seed == 1:
        return str(tops_only(a, b).shape)
    if seed == 2:
        return str(inter_only(a, b).shape)
    if seed == 3:
        return str(areas(a, b).shape)
    if seed == 4:
        return str(area1(a, b).shape)
    return str(full(a, np.ones((3, 4), dtype=np.float32)).shape)
