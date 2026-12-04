# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

"""The scalar UDFs of the ensemble query for CPython, written the way NumPy is fast: array operations instead of loops over trials, boxes and
single elements. The other modules are written for Codon, which compiles such loops; in CPython they cost most of the time. This module
replaces the hot functions of kaggle_tracking and kaggle_detection and offers the entry points of the query (gen_m4_test.py with
M5_UDF_NUMPY=1). K_mat's code also fits all trials at once, in TensorFlow.

The results of soft_nms are the same. The fit uses LAPACK and other summation orders, so it differs in the last bits of float32, and some
frames get another assignment, as between Codon and CPython (compare_numpy_udfs.py)."""

import heapq

import numpy as np
from scipy.optimize import linear_sum_assignment

import kaggle_detection as kd
import kaggle_m4
import kaggle_slices
import kaggle_tracking as kt
import kaggle_udfs

F32 = np.float32


# -------------------------------------------------------------------------------------------------------------------- registration
def _search_drop(sources, targets, num_drop, cost, num_lessconf):
    batch, num_sources = sources.shape[:2]
    num_targets = targets.shape[1]
    kept = num_sources - num_drop
    diff = sources[:, :, None, :] - targets[:, None, :, :]
    dist = np.zeros((batch, num_sources, num_targets + num_drop), dtype=np.float64)
    dist[:, :, :num_targets] = np.einsum("bnmd,bnmd->bnm", diff, diff) + cost
    dist[:, :num_sources - min(num_sources, num_lessconf), num_targets:] = 1.0
    assignments = np.empty((batch, num_sources), dtype=np.int64)
    for b in range(batch):
        assignments[b] = linear_sum_assignment(dist[b])[1]
    not_pad = assignments < num_targets
    index = np.nonzero(not_pad)[1].reshape(batch, kept)
    valid = np.take_along_axis(assignments, index, axis=1)
    temp_targets = np.take_along_axis(targets, valid[:, :, None], axis=1)
    temp_sources = np.take_along_axis(sources, index[:, :, None], axis=1)
    return temp_targets, temp_sources, assignments, valid, not_pad


def icp_fitting(targets, sources, conf_mask, cost2, l2_penalty, num_iter, k, rz, tx, ty, num_harddrop, num_softdrop):
    batch, num_sources = sources.shape[:2]
    l2_matrix = np.eye(4, dtype=F32)[None, :, :] * l2_penalty
    cost = np.broadcast_to(cost2[None, :, :].astype(F32), (batch,) + cost2.shape)
    num_lessconf = int(np.sum(~conf_mask))
    drop_iter = min(num_lessconf, num_harddrop + num_softdrop)
    kept = num_sources - drop_iter
    k, rz, tx, ty = k.copy(), rz.copy(), tx.copy(), ty.copy()
    dev = F32(1e-5)
    for _ in range(num_iter):
        current = kt._transform3(kt._transmatrix(k, rz, tx, ty), sources)
        temp_targets, _ts, _a, _v, not_pad = _search_drop(current, targets, drop_iter, cost, num_lessconf)
        index = np.nonzero(not_pad)[1].reshape(batch, kept)
        temp_sources = np.take_along_axis(sources, index[:, :, None], axis=1)
        original = np.take_along_axis(current, index[:, :, None], axis=1)
        columns = [(kt._transform3(kt._transmatrix(*moved), temp_sources) - original) / dev
                   for moved in ((k + dev, rz, tx, ty), (k, rz + dev, tx, ty), (k, rz, tx + dev, ty), (k, rz, tx, ty + dev))]
        a = np.stack(columns, axis=-1).reshape(batch, kept * 3, 4)
        y = (temp_targets - original).reshape(batch, kept * 3, 1)
        at = a.transpose(0, 2, 1)
        update = np.linalg.solve(at @ a + l2_matrix, at @ y)[:, :, 0]
        k += update[:, 0]
        rz += update[:, 1]
        tx += update[:, 2]
        ty += update[:, 3]
    return icp_final(targets, sources, conf_mask, cost, k, rz, tx, ty, num_harddrop, num_softdrop)


def icp_final(targets, sources, conf_mask, cost, k, rz, tx, ty, num_harddrop, num_softdrop):
    batch, num_sources = sources.shape[:2]
    num_targets = targets.shape[1]
    num_lessconf = int(np.sum(~conf_mask))
    drop_iter = min(num_lessconf, num_harddrop + num_softdrop)
    drop_final = min(num_lessconf, num_harddrop)
    kept = num_sources - drop_iter
    num_remain_t = num_targets - kept
    trans_matrix = kt._transmatrix(k, rz, tx, ty)
    trans_sources = kt._transform3(trans_matrix, sources)
    targets_assigned, sources_assigned, _all, assigned_valid, not_pad = _search_drop(trans_sources, targets, drop_iter, cost, num_lessconf)
    assigned_src = np.nonzero(not_pad)[1].reshape(batch, kept)
    not_assigned_src = np.nonzero(~not_pad)[1].reshape(batch, drop_iter)
    free = np.ones((batch, num_targets), dtype=bool)
    np.put_along_axis(free, assigned_valid, False, axis=1)
    not_assigned_tgt = np.nonzero(free)[1].reshape(batch, num_remain_t)
    trials = np.arange(batch)[:, None]
    targets_re, sources_re, _all2, valid2, not_pad2 = _search_drop(
        trans_sources[trials, not_assigned_src], targets[trials, not_assigned_tgt], drop_final,
        cost[trials[:, :, None], not_assigned_src[:, :, None], not_assigned_tgt[:, None, :]], num_lessconf)
    remain_assign = np.take_along_axis(not_assigned_tgt, valid2, axis=1)
    diff = targets_assigned - sources_assigned
    squared = diff * diff
    residual = np.mean(np.sum(squared, axis=2), axis=1)
    diff2 = targets_re[:, :, :2] - sources_re[:, :, :2]
    final_unsort = np.concatenate([assigned_valid, remain_assign], axis=1)
    argsort_all = np.argsort(np.concatenate([assigned_src, not_assigned_src], axis=1), axis=1)
    not_assigned_src2 = not_assigned_src[not_pad2].reshape(batch, -1)
    argsort_src = np.argsort(np.concatenate([assigned_src, not_assigned_src2], axis=1), axis=1)
    selection = np.concatenate([np.ones(assigned_src.shape, dtype=np.int64), not_pad2.astype(np.int64)], axis=1)
    residual_xy = np.concatenate([np.sum(squared[:, :, :2], axis=2), np.sum(diff2 * diff2, axis=2)], axis=1)
    return kt.IcpBatch(trans_sources, trans_matrix, residual.astype(F32), np.take_along_axis(final_unsort, argsort_src, axis=1), rz,
                       np.take_along_axis(selection, argsort_all, axis=1), np.take_along_axis(residual_xy, argsort_src, axis=1))


def points2points_fitting(targets, sources, num_iter, l2_reg, rot_init):
    """As in kaggle_tracking, with the transform and its four derivatives in one operation."""
    sources = sources.astype(F32)
    n = sources.shape[0]
    dev = F32(1e-5)
    steps = np.zeros((4, 5), dtype=F32)
    steps[np.arange(4), np.arange(1, 5)] = dev
    parameters = np.array([0.0, rot_init, 0.0, 0.0], dtype=F32)
    regularization = F32(l2_reg) * np.eye(4, dtype=F32)
    points = np.broadcast_to(sources[None, :, :2], (5, n, 2))
    for _ in range(num_iter):
        moved = kt._transform3(kt._transmatrix(*(parameters[:, None] + steps)), points)
        a = np.moveaxis((moved[1:] - moved[0]) / dev, 0, -1).reshape(n * 2, 4)
        b = (targets - moved[0]).reshape(n * 2).astype(F32)
        parameters = parameters + np.linalg.solve(a.T @ a + regularization, a.T @ b)
    mat = kt._transmatrix(*parameters[:, None])[0]
    return kt._transform2(mat, sources), mat, *parameters


# ----------------------------------------------------------------------------------------------------------------------- detection
def soft_nms(boxes, scores, score_threshold, max_output_size, iou_threshold=0.70, sigma=0.5):
    """kaggle_detection.soft_nms, with the overlaps of all candidates computed at once."""
    threshold = F32(score_threshold)
    keep = scores > threshold
    boxes = boxes[keep]
    scores = scores[keep]
    top, bottom = np.minimum(boxes[:, 0], boxes[:, 2]), np.maximum(boxes[:, 0], boxes[:, 2])
    left, right = np.minimum(boxes[:, 1], boxes[:, 3]), np.maximum(boxes[:, 1], boxes[:, 3])
    area = (bottom - top) * (right - left)
    inter_h = np.maximum(np.minimum(bottom[:, None], bottom) - np.maximum(top[:, None], top), F32(0))
    inter_w = np.maximum(np.minimum(right[:, None], right) - np.maximum(left[:, None], left), F32(0))
    inter = inter_h * inter_w
    union = area[:, None] + area - inter
    empty = (area[:, None] <= 0) | (area <= 0)
    similarity = np.where(empty, F32(0), inter / np.where(empty, F32(1), union))
    scale = F32(F32(-0.5) / F32(sigma))
    weights = np.exp(((scale * similarity) * similarity).astype(np.float64)).astype(F32)
    threshold = float(threshold)
    queue = [(-score, index, 0) for index, score in enumerate(scores.tolist())]
    heapq.heapify(queue)
    selected, selected_scores = [], []
    while len(selected) < max_output_size and queue:
        negative_score, index, suppress_begin = heapq.heappop(queue)
        score = F32(-negative_score)
        for weight in weights[index, selected[suppress_begin:]][::-1]:
            score = score * weight
            if score <= threshold:
                break
        if score == -negative_score:
            selected.append(index)
            selected_scores.append(score)
        elif score > threshold:
            heapq.heappush(queue, (-float(score), index, len(selected)))
    return boxes[selected].astype(F32).reshape(-1, 4), np.array(selected_scores, dtype=F32)


def decode_candidates(offsets_bytes, centers_bytes, hw_bytes):
    width = int(np.frombuffer(hw_bytes, dtype=np.int32)[1]) // 2
    scores = np.frombuffer(centers_bytes, dtype=F32)
    cells = np.nonzero(scores > F32(0.08))[0]
    offsets = np.frombuffer(offsets_bytes, dtype=F32).reshape(-1, 4)[cells]
    anchors = np.stack([2 * (cells // width) + 1, 2 * (cells % width) + 1], axis=1).astype(F32)
    return np.concatenate([anchors - offsets[:, :2], offsets[:, 2:] + anchors], axis=1), scores[cells]


kt.points2points_fitting = points2points_fitting
kt._search_drop = _search_drop
kt.icp_fitting = icp_fitting
kd.soft_nms = soft_nms
kd.decode_candidates = decode_candidates

iso_ms = kaggle_udfs.iso_ms
frame_axis = kaggle_udfs.frame_axis
player_key = kaggle_udfs.player_key
player_key_loop = kaggle_udfs.player_key_loop
stage2_hw = kd.stage2_hw
stage2_gh = kd.stage2_gh
stage2_gw = kd.stage2_gw
map_size = kd.map_size
helmets7 = kaggle_m4.helmets7
mapper_boxes7 = kaggle_m4.mapper_boxes7
assign_window = kaggle_m4.assign_window
pack_one = kaggle_m4.pack_one
pack_add = kaggle_m4.pack_add
register_slice = kaggle_slices.register_slice
combine_slices = kaggle_slices.combine_slices
