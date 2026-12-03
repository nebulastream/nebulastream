# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M3: steps 3-5 of K_mat's pipeline (registration, tracking, reassignment) as plain Python and numpy, for Codon.
A port of his code in single-model mode:
- ICP_tf_team_batch.py (TensorFlow): make_icp_inputs, random_circle_search, icp_fitting_2d_batch_confdrop_cost,
  random_icp_fitting, points2points_fitting, search_nearest_error, get_nearest_distance;
- the notebook (kmat2019/nfl-1stplace-inference, cell 6): TeamFeaturesHolder, the mapping part of run_mapping_ensemble,
  preprocess_registration, run_registration, prelocation and the frame loop of test_predict_ensemble_batch;
- Tracker.py (pandas, numpy): Tracker_2_w_feature and wbf_ensemble_reassign_player_label with one tracker;
- similaritymat_to_binary.py.
The random numbers come from kaggle_random.Stream (see record_m3.py). TensorFlow's float32 arithmetic is float32 here too;
the numpy parts of his code stay float64. Sets of ints that his code iterates are sorted (CPython iterates small ints in
increasing order).

Use: state = VideoState(view); state.add_frame(frame, helmets, location, simmat, teamvec, players, xy) for every frame in
order; state.finish() gives the submission rows (frame, left, width, top, height, label)."""

import math
import time
from typing import Dict, List, Optional

import numpy as np
from scipy.optimize import linear_sum_assignment

from kaggle_random import Stream

F32 = np.float32


# Typed identities: Codon unwraps an Optional when it is passed to a typed parameter (its numpy does not unwrap one).
def _boxes(x: np.ndarray[np.float32, 2]) -> np.ndarray[np.float32, 2]:
    return x


def _vec32(x: np.ndarray[np.float32, 1]) -> np.ndarray[np.float32, 1]:
    return x


def _names(x: List[str]) -> List[str]:
    return x


# ----------------------------------------------------------------------------------------------------------- profile
class Profile:
    """Seconds and calls per part, for the timing runs (time_recording)."""

    lsa_seconds: float
    lsa_calls: int
    solve_seconds: float
    solve_calls: int
    inputs_seconds: float
    fit_seconds: float
    final_seconds: float

    def __init__(self):
        self.reset()

    def reset(self):
        self.lsa_seconds = 0.0
        self.lsa_calls = 0
        self.solve_seconds = 0.0
        self.solve_calls = 0
        self.inputs_seconds = 0.0
        self.fit_seconds = 0.0
        self.final_seconds = 0.0


PROFILE = Profile()
# The counters are off, because all threads of a free-threaded CPython would wait for the lock of the one object. Set it to True for
# time_recording (kaggle_frames.py).
PROFILING = False


# ----------------------------------------------------------------------------------------------------- small helpers
def _lsa_cols(cost) -> np.ndarray:
    """linear_sum_assignment(cost)[1] of a float32 cost matrix (tf_linear_sum_assignment_batch)."""
    started = time.time()
    cols = linear_sum_assignment(cost.astype(np.float64))[1]
    if PROFILING:
        PROFILE.lsa_seconds += time.time() - started
        PROFILE.lsa_calls += 1
    return cols


def _solve(a, b):
    """x = a^-1 b for a small square float32 matrix, Gaussian elimination with partial pivoting in float32."""
    started = time.time()
    x = _solve_impl(a, b)
    if PROFILING:
        PROFILE.solve_seconds += time.time() - started
        PROFILE.solve_calls += 1
    return x


def _solve_impl(a, b):
    n = a.shape[0]
    m = a.astype(F32).copy()
    x = b.astype(F32).copy()
    for col in range(n):
        pivot = col
        for row in range(col + 1, n):
            if abs(float(m[row, col])) > abs(float(m[pivot, col])):
                pivot = row
        if float(m[pivot, col]) == 0.0:
            raise ValueError("singular matrix")
        if pivot != col:
            m[[col, pivot]] = m[[pivot, col]]
            x[[col, pivot]] = x[[pivot, col]]
        for row in range(col + 1, n):
            factor = F32(m[row, col] / m[col, col])
            m[row, col:] = m[row, col:] - factor * m[col, col:]
            x[row] = x[row] - factor * x[col]
    for col in range(n - 1, -1, -1):
        total = x[col].copy()
        for k in range(col + 1, n):
            total = total - m[col, k] * x[k]
        x[col] = total / m[col, col]
    return x


def _uniform(rng: Stream, shape, minval, maxval):
    count = 1
    for s in shape:
        count *= s
    lo = np.broadcast_to(np.asarray(minval, dtype=F32), shape).reshape(-1)
    hi = np.broadcast_to(np.asarray(maxval, dtype=F32), shape).reshape(-1)
    return rng.uniform(count, lo, hi).reshape(shape)


def _normal(rng: Stream, count: int, mean, stddev):
    mu = np.full(count, F32(mean), dtype=F32)
    sd = np.full(count, F32(stddev), dtype=F32)
    return rng.normal(count, mu, sd)


def _transmatrix(k, rz, tx, ty):
    """get_transmatrix: [T, 3, 3]."""
    exp_k = np.exp(k.astype(F32))
    sin = np.sin(rz.astype(F32))
    cos = np.cos(rz.astype(F32))
    mat = np.zeros((len(k), 3, 3), dtype=F32)
    mat[:, 0, 0] = exp_k * cos
    mat[:, 0, 1] = -(exp_k * sin)
    mat[:, 0, 2] = exp_k * tx
    mat[:, 1, 0] = exp_k * sin
    mat[:, 1, 1] = exp_k * cos
    mat[:, 1, 2] = exp_k * ty
    mat[:, 2, 2] = 1.0
    return mat


def _transform3(mat, points):
    """transform_points with a team axis: [T, n, 3] (x, y, team); the team is not transformed."""
    out = points.copy()
    x = points[:, :, 0]
    y = points[:, :, 1]
    out[:, :, 0] = x * mat[:, 0, 0][:, None] + y * mat[:, 0, 1][:, None] + mat[:, 0, 2][:, None]
    out[:, :, 1] = x * mat[:, 1, 0][:, None] + y * mat[:, 1, 1][:, None] + mat[:, 1, 2][:, None]
    return out


def _transform2(mat, points):
    """transform_points of ICP_tf_team_batch.py for one matrix [3, 3] and points [n, 2]."""
    out = np.zeros(points.shape, dtype=F32)
    out[:, 0] = points[:, 0] * mat[0, 0] + points[:, 1] * mat[0, 1] + mat[0, 2]
    out[:, 1] = points[:, 0] * mat[1, 0] + points[:, 1] * mat[1, 1] + mat[1, 2]
    return out


def _sq_dist(a, b):
    """Squared distances [n, m] of points [n, d] and [m, d], float32."""
    diff = a[:, None, :] - b[None, :, :]
    return np.sum(diff * diff, axis=-1)


# ----------------------------------------------------------------------------------------------------------------- ICP
class IcpInputs:
    targets: np.ndarray[np.float32, 3]
    sources: np.ndarray[np.float32, 3]
    valid_mask: np.ndarray[bool, 1]
    all_invalid_mask: np.ndarray[bool, 1]
    k: np.ndarray[np.float32, 1]
    rz: np.ndarray[np.float32, 1]
    tx: np.ndarray[np.float32, 1]
    ty: np.ndarray[np.float32, 1]
    l2_penalty: np.ndarray[np.float32, 3]

    def __init__(self, targets, sources, valid_mask, all_invalid_mask, k, rz, tx, ty, l2_penalty):
        self.targets = targets
        self.sources = sources
        self.valid_mask = valid_mask
        self.all_invalid_mask = all_invalid_mask
        self.k = k
        self.rz = rz
        self.tx = tx
        self.ty = ty
        self.l2_penalty = l2_penalty

    def concat(self, other):
        """tf.concat of two make_icp_inputs results along the first axis (run_registration)."""
        return IcpInputs(np.concatenate([self.targets, other.targets], axis=0),
                         np.concatenate([self.sources, other.sources], axis=0),
                         np.concatenate([self.valid_mask, other.valid_mask], axis=0),
                         np.concatenate([self.all_invalid_mask, other.all_invalid_mask], axis=0),
                         np.concatenate([self.k, other.k], axis=0), np.concatenate([self.rz, other.rz], axis=0),
                         np.concatenate([self.tx, other.tx], axis=0), np.concatenate([self.ty, other.ty], axis=0),
                         np.concatenate([self.l2_penalty, other.l2_penalty], axis=0))


class IcpParams:
    """A params_set["random"] or params_set["determined"] of the notebook."""

    use_provided_params: bool
    use_random_params: bool
    zoom_params: np.ndarray[np.float32, 1]
    rz_params: np.ndarray[np.float32, 1]
    txy_params: np.ndarray[np.float32, 2]

    def __init__(self, use_provided_params: bool, use_random_params: bool, zoom_params, rz_params, txy_params):
        self.use_provided_params = use_provided_params
        self.use_random_params = use_random_params
        self.zoom_params = np.asarray(zoom_params, dtype=F32)
        self.rz_params = np.asarray(rz_params, dtype=F32)
        self.txy_params = np.asarray(txy_params, dtype=F32)


def _reduce_std(points):
    """tf.math.reduce_std over axis 0 (population), float32."""
    mean = np.mean(points, axis=0)
    diff = points - mean
    return np.sqrt(np.mean(diff * diff, axis=0))


def random_circle_search(rng: Stream, targets, sources, num_try: int):
    num_points = sources.shape[0]
    base_radius = np.sqrt(np.max(np.sum(sources[:, :2] ** 2, axis=-1)))
    xy_min = np.min(targets[:, :2], axis=0)
    xy_max = np.max(targets[:, :2], axis=0)
    centers = _uniform(rng, (num_try, 2), xy_min, xy_max)
    radius = base_radius * np.exp(_uniform(rng, (num_try,), F32(-0.25), F32(0.25)))
    dists = np.sqrt(np.sum((targets[None, :, :] - centers[:, None, :]) ** 2, axis=-1))
    inside = np.sum((dists < radius[:, None]).astype(np.int64), axis=1)
    ok = (inside >= num_points - 2) & (inside <= num_points + 2)
    return centers[ok]


def make_icp_inputs(rng: Stream, targets, sources, confidence, targets_team, sources_team, num_trial: int,
                    is_sideline: bool, team_provided: bool, params: IcpParams, confidence_threshold: float,
                    team_weight: float = 0.1) -> IcpInputs:
    started = time.time()
    result = _make_icp_inputs(rng, targets, sources, confidence, targets_team, sources_team, num_trial, is_sideline,
                              team_provided, params, confidence_threshold, team_weight)
    if PROFILING:
        PROFILE.inputs_seconds += time.time() - started
    return result


def _make_icp_inputs(rng: Stream, targets, sources, confidence, targets_team, sources_team, num_trial: int,
                     is_sideline: bool, team_provided: bool, params: IcpParams, confidence_threshold: float,
                     team_weight: float) -> IcpInputs:
    targets = targets.astype(F32)
    sources = sources.astype(F32)
    targets_team = targets_team.astype(F32) * F32(team_weight)
    sources_team = sources_team.astype(F32) * F32(team_weight)
    valid_mask = confidence > F32(confidence_threshold)
    all_invalid_mask = confidence > F32(1.0)
    sources = sources - np.mean(sources, axis=0)[None, :]
    pi = math.pi
    if is_sideline:
        min_rz_0, max_rz_0, min_rz_1, max_rz_1 = -0.6, 0.6, pi - 0.6, pi + 0.6
    else:
        min_rz_0, max_rz_0, min_rz_1, max_rz_1 = -0.6 + pi / 2, 0.6 + pi / 2, -0.6 - pi / 2, 0.6 - pi / 2
    sigma_k = F32(0.5)
    std_t = _reduce_std(targets)
    std_s = _reduce_std(sources)
    dev_std = np.abs(std_t - std_s)
    std_tx = F32(dev_std[0] + F32(0.05))
    std_ty = F32(dev_std[1] + F32(0.05))
    mean_k = F32(np.log(np.sum(std_t ** 2) / np.sum(std_s ** 2)) / F32(2.0))
    if params.use_provided_params:
        rz_mean = params.rz_params[0]
        rz_std = params.rz_params[1]
        rz = _uniform(rng, (num_trial,), F32(rz_mean - rz_std), F32(rz_mean + rz_std))
        rz_penalty = params.rz_params[2]
        mean_tx = params.txy_params[0, 0]
        mean_ty = params.txy_params[1, 0]
        std_tx = params.txy_params[0, 1]
        std_ty = params.txy_params[1, 1]
        tx_penalty = params.txy_params[0, 2]
        ty_penalty = params.txy_params[1, 2]
        mean_k = params.zoom_params[0]
        sigma_k = params.zoom_params[1]
        k_penalty = params.zoom_params[2]
    else:
        rz_0 = _uniform(rng, (num_trial // 2,), F32(min_rz_0), F32(max_rz_0))
        rz_1 = _uniform(rng, (num_trial - num_trial // 2,), F32(min_rz_1), F32(max_rz_1))
        rz = np.concatenate([rz_0, rz_1])
        rz_penalty = F32(1.0)
        t_mean = np.mean(targets, axis=0)
        mean_tx = t_mean[0]
        mean_ty = t_mean[1]
        tx_penalty = F32(1.0)
        ty_penalty = F32(1.0)
        k_penalty = F32(1.0)
    k = _normal(rng, num_trial, mean_k, sigma_k)
    tx = _normal(rng, num_trial, mean_tx, std_tx)
    ty = _normal(rng, num_trial, mean_ty, std_ty)
    if params.use_random_params:
        circle = random_circle_search(rng, targets, sources, num_trial)
        n = min(circle.shape[0], num_trial // 2)
        tx = np.concatenate([circle[:n, 0], tx[:num_trial - n]])
        ty = np.concatenate([circle[:n, 1], ty[:num_trial - n]])
    t3 = np.concatenate([targets, targets_team.reshape(-1, 1)], axis=-1)
    t3 = np.tile(t3[None, :, :], (num_trial, 1, 1))
    st = sources_team.reshape(1, -1, 1)
    if not team_provided:
        pos_neg = (_uniform(rng, (num_trial, 1, 1), F32(0.0), F32(1.0)) > F32(0.5)).astype(F32)
        st = st * pos_neg + (F32(team_weight) - st) * (F32(1.0) - pos_neg)
    else:
        st = np.tile(st, (num_trial, 1, 1))
    s3 = np.concatenate([np.tile(sources[None, :, :], (num_trial, 1, 1)), st], axis=-1)
    penalty = np.array([k_penalty, rz_penalty, tx_penalty, ty_penalty], dtype=F32)
    l2_penalty = np.tile(penalty.reshape(1, 4, 1), (num_trial, 1, 1))
    return IcpInputs(t3, s3, valid_mask, all_invalid_mask, k.astype(F32), rz.astype(F32), tx.astype(F32),
                     ty.astype(F32), l2_penalty)


class IcpBatch:
    """The results of icp_fitting_2d_batch_confdrop_cost for all trials."""

    trans_sources: np.ndarray[np.float32, 3]
    trans_matrix: np.ndarray[np.float32, 3]
    residual: np.ndarray[np.float32, 1]
    final_assignment: np.ndarray[int, 2]
    rz: np.ndarray[np.float32, 1]
    source_selection: np.ndarray[int, 2]
    residual_xy: np.ndarray[np.float32, 2]

    def __init__(self, trans_sources, trans_matrix, residual, final_assignment, rz, source_selection, residual_xy):
        self.trans_sources = trans_sources
        self.trans_matrix = trans_matrix
        self.residual = residual
        self.final_assignment = final_assignment
        self.rz = rz
        self.source_selection = source_selection
        self.residual_xy = residual_xy


class IcpResult:
    """The trial that random_icp_fitting keeps."""

    trans_sources: np.ndarray[np.float32, 2]
    trans_matrix: np.ndarray[np.float32, 2]
    residual: float
    final_assignment: np.ndarray[int, 1]
    rz: float
    source_selection: np.ndarray[int, 1]
    residual_xy: np.ndarray[np.float32, 1]

    def __init__(self, batch: IcpBatch, best: int):
        self.trans_sources = batch.trans_sources[best]
        self.trans_matrix = batch.trans_matrix[best]
        self.residual = float(batch.residual[best])
        self.final_assignment = batch.final_assignment[best]
        self.rz = float(batch.rz[best])
        self.source_selection = batch.source_selection[best]
        self.residual_xy = batch.residual_xy[best]


def _search_drop(sources, targets, num_drop: int, cost, num_lessconf: int):
    """search_nearest_target_drop: per trial, an assignment of the sources to the targets or to num_drop pad columns
    (free for the num_lessconf least confident sources, which come last)."""
    batch, num_sources = sources.shape[0], sources.shape[1]
    num_targets = targets.shape[1]
    num_can_drop = min(num_sources, num_lessconf)
    assignments = np.zeros((batch, num_sources), dtype=np.int64)
    for b in range(batch):
        dist = _sq_dist(sources[b], targets[b]) + cost[b]
        pad = np.zeros((num_sources, num_drop), dtype=F32)
        pad[:num_sources - num_can_drop, :] = 1.0
        cols = _lsa_cols(np.concatenate([dist, pad], axis=1))
        if len(cols) != num_sources:
            raise ValueError("assignment shorter than the sources")
        assignments[b] = cols
    not_pad = assignments < num_targets
    kept = num_sources - num_drop
    valid = np.zeros((batch, kept), dtype=np.int64)
    temp_targets = np.zeros((batch, kept, targets.shape[2]), dtype=F32)
    temp_sources = np.zeros((batch, kept, sources.shape[2]), dtype=F32)
    for b in range(batch):
        idx = np.nonzero(not_pad[b])[0]
        if len(idx) != kept:
            raise ValueError("pad columns not all used")
        valid[b] = assignments[b, idx]
        temp_targets[b] = targets[b, valid[b]]
        temp_sources[b] = sources[b, idx]
    return temp_targets, temp_sources, assignments, valid, not_pad


def icp_fitting(targets, sources, conf_mask, cost2, l2_penalty, num_iter: int, k, rz, tx, ty, num_harddrop: int,
                num_softdrop: int) -> IcpBatch:
    """icp_fitting_2d_batch_confdrop_cost."""
    batch, num_targets = targets.shape[0], targets.shape[1]
    num_sources = sources.shape[1]
    eye = np.eye(4, dtype=F32)
    l2_matrix = eye[None, :, :] * l2_penalty  # [T, 4, 4]
    cost = np.tile(cost2[None, :, :].astype(F32), (batch, 1, 1))
    num_lessconf = int(np.sum(1 - conf_mask.astype(np.int64)))
    drop_iter = min(num_lessconf, num_harddrop + num_softdrop)
    drop_final = min(num_lessconf, num_harddrop)
    k = k.copy()
    rz = rz.copy()
    tx = tx.copy()
    ty = ty.copy()
    dev = F32(1e-5)
    for _ in range(num_iter):
        current = _transform3(_transmatrix(k, rz, tx, ty), sources)
        temp_targets, _ts, _a, _v, not_pad = _search_drop(current, targets, drop_iter, cost, num_lessconf)
        kept = num_sources - drop_iter
        temp_sources = np.zeros((batch, kept, 3), dtype=F32)
        for b in range(batch):
            temp_sources[b] = sources[b, np.nonzero(not_pad[b])[0]]
        original = _transform3(_transmatrix(k, rz, tx, ty), temp_sources)
        d_k = (_transform3(_transmatrix(k + dev, rz, tx, ty), temp_sources) - original) / dev
        d_rz = (_transform3(_transmatrix(k, rz + dev, tx, ty), temp_sources) - original) / dev
        d_tx = (_transform3(_transmatrix(k, rz, tx + dev, ty), temp_sources) - original) / dev
        d_ty = (_transform3(_transmatrix(k, rz, tx, ty + dev), temp_sources) - original) / dev
        delta = temp_targets - original
        for b in range(batch):
            a = np.stack([d_k[b], d_rz[b], d_tx[b], d_ty[b]], axis=-1).reshape(kept * 3, 4)
            y = delta[b].reshape(kept * 3, 1)
            xtx = a.T @ a + l2_matrix[b]
            update = _solve(xtx, a.T @ y).reshape(4)
            k[b] = k[b] + update[0]
            rz[b] = rz[b] + update[1]
            tx[b] = tx[b] + update[2]
            ty[b] = ty[b] + update[3]
    return icp_final(targets, sources, conf_mask, cost2, k, rz, tx, ty, num_harddrop, num_softdrop)


def icp_final(targets, sources, conf_mask, cost2, k, rz, tx, ty, num_harddrop: int, num_softdrop: int) -> IcpBatch:
    started = time.time()
    result = _icp_final(targets, sources, conf_mask, cost2, k, rz, tx, ty, num_harddrop, num_softdrop)
    if PROFILING:
        PROFILE.final_seconds += time.time() - started
    return result


def _icp_final(targets, sources, conf_mask, cost2, k, rz, tx, ty, num_harddrop: int, num_softdrop: int) -> IcpBatch:
    """The end of icp_fitting_2d_batch_confdrop_cost after the iterations: the hard assignment of every trial with its
    transform (k, rz, tx, ty), the reassignment of the dropped sources, the residuals."""
    batch, num_targets = targets.shape[0], targets.shape[1]
    num_sources = sources.shape[1]
    cost = np.tile(cost2[None, :, :].astype(F32), (batch, 1, 1))
    num_lessconf = int(np.sum(1 - conf_mask.astype(np.int64)))
    drop_iter = min(num_lessconf, num_harddrop + num_softdrop)
    drop_final = min(num_lessconf, num_harddrop)
    trans_matrix = _transmatrix(k, rz, tx, ty)
    trans_sources = _transform3(trans_matrix, sources)
    # final_search_nearest_target_drop
    targets_assigned, sources_assigned, assigned_all, assigned_valid, not_pad = _search_drop(
        trans_sources, targets, drop_iter, cost, num_lessconf)
    kept = num_sources - drop_iter
    num_remain_t = num_targets - kept
    assigned_src = np.zeros((batch, kept), dtype=np.int64)
    not_assigned_src = np.zeros((batch, drop_iter), dtype=np.int64)
    not_assigned_tgt = np.zeros((batch, num_remain_t), dtype=np.int64)
    for b in range(batch):
        assigned_src[b] = np.nonzero(not_pad[b])[0]
        not_assigned_src[b] = np.nonzero(~not_pad[b])[0]
        used = set()
        for v in assigned_all[b]:
            used.add(int(v))
        rest = [t for t in range(num_targets) if t not in used]
        if len(rest) != num_remain_t:
            raise ValueError("remaining targets differ between trials")
        not_assigned_tgt[b] = np.array(rest, dtype=np.int64)
    sources_remain = np.zeros((batch, drop_iter, 3), dtype=F32)
    targets_remain = np.zeros((batch, num_remain_t, 3), dtype=F32)
    cost_remain = np.zeros((batch, drop_iter, num_remain_t), dtype=F32)
    for b in range(batch):
        sources_remain[b] = trans_sources[b, not_assigned_src[b]]
        targets_remain[b] = targets[b, not_assigned_tgt[b]]
        cost_remain[b] = cost[b][not_assigned_src[b]][:, not_assigned_tgt[b]]
    targets_re, sources_re, _all2, valid2, not_pad2 = _search_drop(sources_remain, targets_remain, drop_final,
                                                                  cost_remain, num_lessconf)
    remain_assign = np.zeros(valid2.shape, dtype=np.int64)
    for b in range(batch):
        remain_assign[b] = not_assigned_tgt[b, valid2[b]]
    diff = targets_assigned - sources_assigned
    residual = np.mean(np.sum(diff * diff, axis=2), axis=1)
    res_xy = np.sum(diff[:, :, :2] * diff[:, :, :2], axis=2)
    diff2 = targets_re[:, :, :2] - sources_re[:, :, :2]
    res_re_xy = np.sum(diff2 * diff2, axis=2)
    final_unsort = np.concatenate([assigned_valid, remain_assign], axis=1)
    argsort_all = np.argsort(np.concatenate([assigned_src, not_assigned_src], axis=1), axis=1)
    not_assigned_src2 = np.zeros((batch, int(np.sum(not_pad2[0])) if batch > 0 else 0), dtype=np.int64)
    for b in range(batch):
        not_assigned_src2[b] = not_assigned_src[b, np.nonzero(not_pad2[b])[0]]
    argsort_src = np.argsort(np.concatenate([assigned_src, not_assigned_src2], axis=1), axis=1)
    selection = np.concatenate([np.ones(assigned_src.shape, dtype=np.int64), not_pad2.astype(np.int64)], axis=1)
    residual_xy = np.concatenate([res_xy, res_re_xy], axis=1)
    final = np.zeros(final_unsort.shape, dtype=np.int64)
    sel = np.zeros(selection.shape, dtype=np.int64)
    rxy = np.zeros(residual_xy.shape, dtype=F32)
    for b in range(batch):
        final[b] = final_unsort[b, argsort_src[b]]
        sel[b] = selection[b, argsort_all[b]]
        rxy[b] = residual_xy[b, argsort_src[b]]
    return IcpBatch(trans_sources, trans_matrix, residual.astype(F32), final, rz, sel, rxy)


def random_icp_fitting(inputs: IcpInputs, cost, num_fitting_iter: int, num_harddrop: int, num_softdrop: int) -> IcpResult:
    started = time.time()
    result = _random_icp_fitting(inputs, cost, num_fitting_iter, num_harddrop, num_softdrop)
    if PROFILING:
        PROFILE.fit_seconds += time.time() - started
    return result


def _random_icp_fitting(inputs: IcpInputs, cost, num_fitting_iter: int, num_harddrop: int,
                        num_softdrop: int) -> IcpResult:
    first = icp_fitting(inputs.targets, inputs.sources, inputs.valid_mask, cost, inputs.l2_penalty, num_fitting_iter,
                        inputs.k, inputs.rz, inputs.tx, inputs.ty, num_harddrop, num_softdrop)
    current = IcpResult(first, int(np.argmin(first.residual)))
    num_sources = inputs.sources.shape[1]
    for threshold, divisor, limit in ((-6.0, 5, 2), (-3.0, 3, 4)):
        if math.log(current.residual) > threshold:
            num_drop = min(limit, max(0, num_sources // divisor))
            drop = icp_fitting(inputs.targets, inputs.sources, inputs.all_invalid_mask, cost, inputs.l2_penalty,
                               num_fitting_iter, inputs.k, inputs.rz, inputs.tx, inputs.ty, num_harddrop,
                               num_drop + num_softdrop)
            best = int(np.argmin(drop.residual))
            if math.log(current.residual) - math.log(float(drop.residual[best])) > 1.0:
                current = IcpResult(drop, best)
    return current


def points2points_fitting(targets, sources, num_iter: int, l2_reg: float, rot_init: float):
    """For one batch: targets and sources [n, 2]; tf.linalg.lstsq(fast=True) = (A^T A + l2 I)^-1 A^T b."""
    k = np.zeros(1, dtype=F32)
    rz = np.full(1, F32(rot_init), dtype=F32)
    tx = np.zeros(1, dtype=F32)
    ty = np.zeros(1, dtype=F32)
    n = sources.shape[0]
    dev = F32(1e-5)
    src = sources[None, :, :].astype(F32)

    def transform(kk, rr, xx, yy):
        mat = _transmatrix(kk, rr, xx, yy)
        return _transform2(mat[0], src[0])

    for _ in range(num_iter):
        original = transform(k, rz, tx, ty)
        d_k = (transform(k + dev, rz, tx, ty) - original) / dev
        d_rz = (transform(k, rz + dev, tx, ty) - original) / dev
        d_tx = (transform(k, rz, tx + dev, ty) - original) / dev
        d_ty = (transform(k, rz, tx, ty + dev) - original) / dev
        b = (targets - original).reshape(n * 2, 1).astype(F32)
        a = np.stack([d_k, d_rz, d_tx, d_ty], axis=-1).reshape(n * 2, 4)
        ata = a.T @ a + F32(l2_reg) * np.eye(4, dtype=F32)
        update = _solve(ata, a.T @ b).reshape(4)
        k = k + update[0]
        rz = rz + update[1]
        tx = tx + update[2]
        ty = ty + update[3]
    mat = _transmatrix(k, rz, tx, ty)
    return _transform2(mat[0], sources.astype(F32)), mat[0], k[0], rz[0], tx[0], ty[0]


def search_nearest_error(sources, targets):
    dist = _sq_dist(sources, targets)
    assignments = _lsa_cols(dist)
    assigned_targets = targets[assignments]
    used = set()
    for a in assignments:
        used.add(int(a))
    rest = np.array([t for t in range(targets.shape[0]) if t not in used], dtype=np.int64)
    not_assigned = targets[rest] if len(rest) > 0 else np.zeros((0, 2), dtype=F32)
    diff = sources - assigned_targets
    error = np.mean(np.sum(diff * diff, axis=-1))
    return error, assigned_targets, assignments, not_assigned


def get_nearest_distance(sources, targets):
    """Squared distances to the nearest target (per source) and to the nearest source (per target); +inf when empty, as
    tf.reduce_min."""
    if sources.shape[0] == 0 or targets.shape[0] == 0:
        return (np.full(sources.shape[0], np.inf, dtype=F32), np.full(targets.shape[0], np.inf, dtype=F32))
    dist = _sq_dist(sources, targets)
    return np.min(dist, axis=1), np.min(dist, axis=0)


# --------------------------------------------------------------------------------------------- team features, simmat
class TeamFeaturesHolder:
    team_h_mean: np.ndarray[float, 1]
    team_v_mean: np.ndarray[float, 1]
    count_h: int
    count_v: int
    update_freq: int
    add_threshold: float
    softmax_temperature: float
    provided: bool

    def __init__(self, num_features: int, update_freq: int = 100, add_threshold: float = 0.2,
                 softmax_temperature: float = 2.0):
        self.team_h_mean = np.zeros(num_features)
        self.team_v_mean = np.zeros(num_features)
        self.count_h = 0
        self.count_v = 0
        self.update_freq = update_freq
        self.add_threshold = add_threshold
        self.softmax_temperature = softmax_temperature
        self.provided = False

    def add(self, pred_label, assign_label, features):
        limit = self.add_threshold if self.provided else self.add_threshold * 2
        survive = np.abs(assign_label - pred_label) < limit
        assign_label = assign_label[survive]
        features = features[survive]
        h_features = features[assign_label > 0.5]
        v_features = features[assign_label < 0.5]
        num_h = h_features.shape[0]
        num_v = v_features.shape[0]
        if num_h > 0:
            count = self.count_h if self.count_h < self.update_freq else self.update_freq
            self.team_h_mean = (self.team_h_mean * count + np.sum(h_features, axis=0)) / (count + num_h)
        if num_v > 0:
            count = self.count_v if self.count_v < self.update_freq else self.update_freq
            self.team_v_mean = (self.team_v_mean * count + np.sum(v_features, axis=0)) / (count + num_v)
        self.count_h += num_h
        self.count_v += num_v

    def predict(self, features):
        """The team (H) probability per box, or None before enough boxes of both teams."""
        if self.count_h >= self.update_freq and self.count_v >= self.update_freq:
            h_sim = np.dot(features, self.team_h_mean) * self.softmax_temperature
            v_sim = np.dot(features, self.team_v_mean) * self.softmax_temperature
            self.provided = True
            return np.clip(np.exp(h_sim) / (np.exp(h_sim) + np.exp(v_sim)), 0.0, 1.0)
        return None


def similarity_matrix_to_team(simmat, threshold: float = 0.5):
    n = simmat.shape[0]
    index_list = list(range(n))
    simmat = simmat * (1.0 - np.eye(n))
    original = simmat.copy()
    team_a = []
    argmax = int(np.argmax(simmat))
    row = argmax % n
    team_a.append(index_list[row])
    del index_list[row]
    columns = [c for c in range(n) if c != row]
    while len(columns) > 0:
        sim_mean = np.mean(original[team_a][:, columns], axis=0)
        best = int(np.argmax(sim_mean))
        if sim_mean[best] < threshold:
            break
        team_a.append(index_list[best])
        del columns[best]
        del index_list[best]
    team_b = index_list
    scores = np.zeros(n)
    a_pos = np.sum(original[team_a][:, team_a], axis=-1)
    a_neg = np.sum(1.0 - original[team_a][:, team_b], axis=-1)
    for i in range(len(team_a)):
        scores[team_a[i]] = (a_pos[i] + a_neg[i]) / (n - 1)
    if len(team_b) > 0:
        b_pos = np.sum(original[team_b][:, team_b], axis=-1)
        b_neg = np.sum(1.0 - original[team_b][:, team_a], axis=-1)
        for i in range(len(team_b)):
            scores[team_b[i]] = 1.0 - (b_pos[i] + b_neg[i]) / (n - 1)
    return scores.astype(F32)


# ------------------------------------------------------------------------------------------------------------- helmets
class Helmets:
    """The rows of current_frame_helmets (a pandas DataFrame in the notebook): boxes, conf, map location, team features
    and team prediction. Columns stay in the dtypes of the notebook (float32, team_pred float64 or float32)."""

    team_f32: bool
    top: np.ndarray[np.float32, 1]
    left: np.ndarray[np.float32, 1]
    height: np.ndarray[np.float32, 1]
    width: np.ndarray[np.float32, 1]
    conf: np.ndarray[np.float32, 1]
    bottom: np.ndarray[np.float32, 1]
    right: np.ndarray[np.float32, 1]
    loc: np.ndarray[np.float32, 2]
    feat: np.ndarray[np.float32, 2]
    team_pred: np.ndarray[float, 1]

    def __init__(self, top, left, height, width, conf, bottom, right, loc, feat, team_pred, team_f32: bool = False):
        self.team_f32 = team_f32  # team_pred holds float32 values (from the similarity matrix)
        self.top = top
        self.left = left
        self.height = height
        self.width = width
        self.conf = conf
        self.bottom = bottom
        self.right = right
        self.loc = loc
        self.feat = feat
        self.team_pred = team_pred

    def __len__(self) -> int:
        return len(self.conf)

    def take(self, index):
        """Rows by integer index array or boolean mask (df[mask], df.iloc[index])."""
        return Helmets(self.top[index], self.left[index], self.height[index], self.width[index], self.conf[index],
                       self.bottom[index], self.right[index], self.loc[index], self.feat[index], self.team_pred[index],
                       self.team_f32)

    def copy(self):
        return self.take(np.arange(len(self)))

    def concat(self, other):
        return Helmets(np.concatenate([self.top, other.top]), np.concatenate([self.left, other.left]),
                       np.concatenate([self.height, other.height]), np.concatenate([self.width, other.width]),
                       np.concatenate([self.conf, other.conf]), np.concatenate([self.bottom, other.bottom]),
                       np.concatenate([self.right, other.right]), np.concatenate([self.loc, other.loc]),
                       np.concatenate([self.feat, other.feat]), np.concatenate([self.team_pred, other.team_pred]),
                       self.team_f32)

    def tlbr(self):
        return np.stack([self.top, self.left, self.bottom, self.right], axis=-1)


# ------------------------------------------------------------------------------------------------------------- tracker
def iou_matrix(boxes_0, boxes_1):
    """Tracker._get_iou_matrix and get_iou_matrix: [N0, N1] of top/left/bottom/right boxes."""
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


def _lsa_max(matrix):
    rows, cols = linear_sum_assignment(np.asarray(matrix, dtype=np.float64), maximize=True)
    return rows, cols


class HistEntry:
    assignment: Optional[List[str]]
    boxes: Optional[np.ndarray[np.float32, 2]]
    frame: int
    track_id: np.ndarray[int, 1]
    feature: Optional[np.ndarray[np.float32, 2]]
    lost_track_ids: List[int]
    lost_track_boxes: List[np.ndarray[np.float32, 1]]

    def __init__(self, assignment: Optional[List[str]], boxes: Optional[np.ndarray[np.float32, 2]], frame: int,
                 track_id: np.ndarray[int, 1], feature: Optional[np.ndarray[np.float32, 2]], lost_track_ids: List[int],
                 lost_track_boxes: List[np.ndarray[np.float32, 1]]):
        self.assignment = assignment
        self.boxes = boxes
        self.frame = frame
        self.track_id = track_id
        self.feature = feature
        self.lost_track_ids = lost_track_ids
        self.lost_track_boxes = lost_track_boxes

    def copy(self):
        return HistEntry(self.assignment, self.boxes, self.frame, self.track_id, self.feature, self.lost_track_ids,
                         self.lost_track_boxes)


class Tracker:
    """Tracker_2_w_feature(0.3) for one play and view; dicts keyed by frame instead of "game_play_view_frame". The
    fields that his code writes but never reads (box_history_loc, box_history_mask, box_to_feature) are left out."""

    iou_threshold: float
    info: Dict[int, Dict[int, str]]
    weights: Dict[int, Dict[int, float]]
    iou_weights: Dict[int, Dict[int, float]]
    tracking_speed: Dict[int, np.ndarray[float, 1]]
    box_to_id: Dict[int, np.ndarray[int, 1]]
    box_history: Dict[int, np.ndarray[np.float32, 2]]
    box_history_conf: Dict[int, np.ndarray[np.float32, 1]]
    track_locations: Dict[int, List[np.ndarray[np.float32, 1]]]
    track_errors: Dict[int, List[float]]
    current_id: int
    max_retracking_interval: int
    hist: List[HistEntry]
    step: str

    def __init__(self, iou_threshold: float = 0.3):
        self.iou_threshold = iou_threshold
        self.info = {}  # track id -> {frame: player}, in insertion order
        self.weights = {}
        self.iou_weights = {}
        self.tracking_speed = {}
        self.box_to_id = {}
        self.box_history = {}
        self.box_history_conf = {}
        self.track_locations = {}
        self.track_errors = {}
        self.current_id = 0
        self.max_retracking_interval = 6
        self.step = ""  # the step of predict_and_add that runs (for error messages)
        self.hist = [HistEntry(None, None, -1, np.zeros(0, dtype=np.int64), None, [], [])
                     for _ in range(self.max_retracking_interval + 1)]

    # --- Tracker
    def ious_to_weight(self, ious):
        return np.maximum(0.8 - ious, 0.01 / 2)

    def add_tracking_box_id(self, frame: int, new_track_id, players, weight, ious):
        ious_weight = self.ious_to_weight(ious)
        self.box_to_id[frame] = new_track_id
        for i in range(len(new_track_id)):
            t_id = int(new_track_id[i])
            if t_id in self.info:
                self.info[t_id][frame] = str(players[i])
                self.weights[t_id][frame] = float(weight[i])
                self.iou_weights[t_id][frame] = float(ious_weight[i])
            else:
                self.info[t_id] = {frame: str(players[i])}
                self.weights[t_id] = {frame: float(weight[i])}
                self.iou_weights[t_id] = {frame: float(ious_weight[i])}

    def set_box_history(self, frame: int, boxes, conf):
        self.box_history[frame] = boxes
        self.box_history_conf[frame] = conf

    def add_box_history_and_id(self, frame: int, boxes, assigned_id, ious, conf: float):
        if frame not in self.box_history:
            raise KeyError("no box history for the frame")
        ious_mask = np.max(iou_matrix(self.box_history[frame], boxes), axis=0) < 0.6
        boxes = boxes[ious_mask]
        assigned_id = assigned_id[ious_mask]
        ious = ious[ious_mask]
        ious_weight = self.ious_to_weight(ious)
        self.box_history[frame] = np.concatenate([self.box_history[frame], boxes], axis=0)
        confs = conf * np.ones(len(boxes), dtype=F32)
        self.box_history_conf[frame] = np.concatenate([self.box_history_conf[frame], confs], axis=0)
        self.box_to_id[frame] = np.concatenate([self.box_to_id[frame], assigned_id], axis=0)
        for i in range(len(assigned_id)):
            t_id = int(assigned_id[i])
            self.info[t_id][frame] = "invalid_player"
            self.weights[t_id][frame] = 0.0
            self.iou_weights[t_id][frame] = float(ious_weight[i])

    def add_tracking_speed(self, track_boxes_0, track_boxes_1, track_id, new_ids, update_ratio: float = 0.5):
        for t_id in new_ids:
            self.tracking_speed[int(t_id)] = np.array([0.0, 0.0])
        if track_boxes_0 is not None:
            cx_0 = (track_boxes_0[:, 1] + track_boxes_0[:, 3]) / 2.0
            cy_0 = (track_boxes_0[:, 0] + track_boxes_0[:, 2]) / 2.0
            cx_1 = (track_boxes_1[:, 1] + track_boxes_1[:, 3]) / 2.0
            cy_1 = (track_boxes_1[:, 0] + track_boxes_1[:, 2]) / 2.0
            vx = cx_1 - cx_0
            vy = cy_1 - cy_0
            for i in range(len(track_id)):
                t_id = int(track_id[i])
                self.tracking_speed[t_id] = (self.tracking_speed[t_id] * (1.0 - update_ratio)
                                             + np.array([float(vx[i]), float(vy[i])]) * update_ratio)

    def estimate_current_frame_box(self, previous_boxes, previous_tracked_id):
        speeds = np.array([self.tracking_speed[int(t_id)] for t_id in previous_tracked_id])
        vyvxvyvx = np.concatenate([speeds, speeds], axis=-1)[:, ::-1]
        return previous_boxes + vyvxvyvx

    def predict_by_iou(self, boxes_0, boxes_1, iou_threshold: float = 0.0):
        threshold = iou_threshold if iou_threshold else self.iou_threshold
        ious = iou_matrix(boxes_0, boxes_1)
        b0, b1 = _lsa_max(ious)
        scores = ious[b0, b1]
        mask = scores > threshold
        return b0[mask], b1[mask], scores[mask]

    # --- Tracker_2
    def get_location(self, track_ids, box_ids):
        locations = []
        valid = []
        invalid = []
        for i in range(len(track_ids)):
            t_id = int(track_ids[i])
            b_id = int(box_ids[i])
            location_hist = self.track_locations[t_id]
            error_hist = self.track_errors[t_id]
            num_hist = min(len(location_hist), 10)
            loc = np.array(location_hist[len(location_hist) - num_hist:])
            err = np.array(error_hist[len(error_hist) - num_hist:])
            loc = loc[err < -2.0]
            if loc.shape[0] > 2 and np.max(np.std(loc, axis=0)) < 0.1:
                weight = np.arange(1, loc.shape[0] + 1).reshape(-1, 1)
                locations.append(np.sum(loc * weight, axis=0) / np.sum(weight))
                valid.append(b_id)
            else:
                invalid.append(b_id)
        return locations, valid, invalid

    def update_location(self, track_ids, new_locations, icp_errors):
        for i in range(len(track_ids)):
            t_id = int(track_ids[i])
            if t_id in self.track_locations:
                self.track_locations[t_id].append(new_locations[i])
                self.track_errors[t_id].append(float(icp_errors[i]))
            else:
                self.track_locations[t_id] = [new_locations[i]]
                self.track_errors[t_id] = [float(icp_errors[i])]

    def precheck_iou(self, current_boxes, iou_threshold: float, track_length_thresh: int = 2):
        """The indices of the current boxes that continue a track longer than track_length_thresh (empty when his code
        gives None)."""
        if len(current_boxes) > 0 and self.hist[0].boxes is not None:
            p_idx, c_idx, _ = self.predict_by_iou(_boxes(self.hist[0].boxes), current_boxes, iou_threshold)
            tracked_id = self.box_to_id[self.hist[0].frame][p_idx]
            mask = np.array([len(self.info[int(t)]) > track_length_thresh for t in tracked_id], dtype=bool)
            return c_idx[mask]
        return np.zeros(0, dtype=np.int64)

    def precheck_and_get_location(self, current_boxes):
        """(found, box indices with a stable tracked location, the other box indices, the locations); found is False
        where his code gives None."""
        none = (False, np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.int64), np.zeros((0, 2), dtype=np.float64))
        if len(current_boxes) > 0 and self.hist[0].boxes is not None:
            p_idx, c_idx, _ = self.predict_by_iou(_boxes(self.hist[0].boxes), current_boxes)
            used = set()
            for c in c_idx:
                used.add(int(c))
            low_iou = [i for i in range(len(current_boxes)) if i not in used]
            tracked_id = self.box_to_id[self.hist[0].frame][p_idx]
            locations, valid, invalid = self.get_location(tracked_id, c_idx)
            if len(valid) < 2:
                return none
            loc = np.zeros((len(locations), 2), dtype=np.float64)
            for i in range(len(locations)):
                loc[i] = locations[i]
            return (True, np.array(valid, dtype=np.int64), np.array(invalid + low_iou, dtype=np.int64), loc)
        return none

    # --- Tracker_2_w_feature
    def predict_by_iou_feature_assignment(self, boxes_0, boxes_1, f0, f1, a0, a1, feature_weight: float = 0.2,
                                          assign_weight: float = 0.2):
        ious = iou_matrix(boxes_0, boxes_1)
        diff = f0[:, None, :] - f1[None, :, :]
        dist_cost = -feature_weight * np.sum(diff * diff, axis=-1)
        dist_cost = np.where(ious > self.iou_threshold, dist_cost, -4.0)
        same = np.zeros(ious.shape)
        for i in range(len(a0)):
            for j in range(len(a1)):
                if str(a0[i]) == str(a1[j]):
                    same[i, j] = 1.0
        assign_cost = np.where(ious > self.iou_threshold, assign_weight * same, 0.0)
        b0, b1 = _lsa_max(ious + dist_cost + assign_cost)
        scores = ious[b0, b1]
        mask = scores > self.iou_threshold
        return b0[mask], b1[mask], scores[mask]

    def predict_and_add(self, frame: int, assigned_player, current_boxes, locations, icp_errors, player_feature,
                        weight, conf):
        self.step = "history"
        self.set_box_history(frame, current_boxes, conf)
        n = len(current_boxes)
        if n == 0:
            return
        new_track_id = self.current_id + np.arange(n)
        new_ious = np.ones(n)
        h0 = self.hist[0]
        self.step = "match"
        if h0.boxes is not None:
            h0_boxes = _boxes(h0.boxes)
            prev_boxes = self.estimate_current_frame_box(h0_boxes, h0.track_id)
            p_idx, c_idx, ious = self.predict_by_iou_feature_assignment(prev_boxes, current_boxes,
                                                                        _boxes(h0.feature), player_feature,
                                                                        _names(h0.assignment), assigned_player)
            tracked_id = self.box_to_id[h0.frame][p_idx]
            new_track_id[c_idx] = tracked_id
            new_ious[c_idx] = ious
            assigned_set = set()
            for c in c_idx:
                assigned_set.add(int(c))
            not_assigned = [i for i in range(n) if i not in assigned_set]
            num_new = n - len(c_idx)
            new_ids = self.current_id + np.arange(num_new)
            new_track_id[np.array(not_assigned, dtype=np.int64)] = new_ids
            p_track = h0_boxes[p_idx]
            c_track = current_boxes[c_idx]
        else:
            p_track = None
            c_track = None
            tracked_id = np.zeros(0, dtype=np.int64)
            num_new = n
            new_ids = self.current_id + np.arange(num_new)
            not_assigned = list(range(num_new))
        if num_new > 0:
            not_assigned_boxes = current_boxes[np.array(not_assigned, dtype=np.int64)]
            for i in range(self.max_retracking_interval):
                if len(not_assigned_boxes) > 0 and len(self.hist[i].lost_track_ids) > 0:
                    self.step = f"retrack {i}"
                    candidate_boxes = np.array(self.hist[i].lost_track_boxes)
                    candidate_ids = self.hist[i].lost_track_ids
                    p_idx, c_idx, ious = self.predict_by_iou(candidate_boxes, not_assigned_boxes)
                    average_boxes = (candidate_boxes[p_idx] + not_assigned_boxes[c_idx]) / 2
                    re_assigned_id = np.array(candidate_ids, dtype=np.int64)[p_idx]
                    # As in Tracker.py: c_idx indexes the remaining boxes, but not_assigned keeps all of them.
                    re_assign = np.array(not_assigned, dtype=np.int64)[c_idx]
                    for j in range(i + 1):
                        self.add_box_history_and_id(frame - (j + 1), average_boxes, re_assigned_id, ious, 0.1)
                    new_track_id[re_assign] = re_assigned_id
                    new_ious[re_assign] = ious
                    matched = set()
                    for p in p_idx:
                        matched.add(int(p))
                    still_lost = [idx for idx in range(len(candidate_ids)) if idx not in matched]
                    self.hist[i].lost_track_ids = [self.hist[i].lost_track_ids[idx] for idx in still_lost]
                    self.hist[i].lost_track_boxes = [self.hist[i].lost_track_boxes[idx] for idx in still_lost]
                    found = set()
                    for c in c_idx:
                        found.add(int(c))
                    still_not = [idx for idx in range(len(not_assigned_boxes)) if idx not in found]
                    if len(still_not) > 0:
                        not_assigned_boxes = not_assigned_boxes[np.array(still_not, dtype=np.int64)]
                    else:
                        break
        self.step = "speed"
        self.add_tracking_speed(p_track, c_track, tracked_id, new_ids)
        self.step = "box id"
        self.add_tracking_box_id(frame, new_track_id, assigned_player, weight, new_ious)
        self.step = "location"
        self.update_location(new_track_id, locations, icp_errors)
        self.current_id += num_new
        self.step = "hist"
        for i in range(self.max_retracking_interval - 1, -1, -1):
            self.hist[i + 1] = self.hist[i].copy()
        lost_ids = []
        lost_boxes = []
        current_ids = set()
        for t in new_track_id:
            current_ids.add(int(t))
        for i in range(len(h0.track_id)):
            if int(h0.track_id[i]) in current_ids:
                continue
            lost_ids.append(int(h0.track_id[i]))
            lost_boxes.append(_boxes(h0.boxes)[i])
        self.hist[0] = HistEntry(assigned_player, current_boxes, frame, new_track_id, player_feature, lost_ids,
                                 lost_boxes)

    def player_scores(self, frame: int):
        """The vote of wbf_ensemble_reassign_player_label for this tracker: the labels in the order of their first
        appearance, and per label the score of each box of the frame (zero where the box's track never had the label)."""
        track_ids = self.box_to_id[frame]
        num_box = len(track_ids)
        labels = []
        label_index = {}
        scores_by_label = {}
        for box_idx in range(num_box):
            t_id = int(track_ids[box_idx])
            track_info = self.info[t_id]
            frame_list = list(track_info.keys())
            frame_idx = frame_list.index(frame)
            weights = np.array(list(self.weights[t_id].values()))
            iou_weights = np.cumsum(np.array(list(self.iou_weights[t_id].values())))
            decay = 2.5 ** (-np.abs(iou_weights - iou_weights[frame_idx])) * 2
            scores = weights * decay
            players_score = {}
            players = list(track_info.values())
            for i in range(len(players)):
                player = players[i]
                if player == "invalid_player":
                    continue
                if player in players_score:
                    players_score[player] += float(scores[i])
                else:
                    players_score[player] = float(scores[i])
                    if player not in label_index:
                        label_index[player] = len(labels)
                        labels.append(player)
            for p, s in players_score.items():
                if p not in scores_by_label:
                    scores_by_label[p] = np.zeros(num_box)
                scores_by_label[p][box_idx] = s
        return labels, scores_by_label

    def reassign(self, frame: int):
        """wbf_ensemble_reassign_player_label with this tracker only: (boxes, labels) of the frame."""
        num_box = len(self.box_to_id[frame])
        labels, scores_by_label = self.player_scores(frame)
        cost = np.zeros((num_box, len(labels)))
        for j in range(len(labels)):
            if labels[j] in scores_by_label:
                cost[:, j] = scores_by_label[labels[j]]
        boxes = self.box_history[frame]
        pred_idx, players_idx = _lsa_max(cost)
        out_boxes = []
        out_labels = []
        for i in range(len(pred_idx)):
            if cost[pred_idx[i], players_idx[i]] != 0:
                out_boxes.append(boxes[pred_idx[i]])
                out_labels.append(labels[players_idx[i]])
        return out_boxes, out_labels


# ------------------------------------------------------------------------------------------------------- registration
class Params:
    """params_set of the notebook."""

    random: Optional[IcpParams]
    determined: Optional[IcpParams]
    lost_track_frame: int
    side_fixed: bool
    conf_threshold: float
    num_harddrop: int
    num_softdrop: int
    base_angle: float
    hist_rot_angles: List[float]
    xy_location_filtered: Optional[np.ndarray[np.float32, 1]]
    team_provided: bool

    def __init__(self):
        self.random = None
        self.determined = None
        self.lost_track_frame = 0
        self.side_fixed = False
        self.conf_threshold = 0.4
        self.num_harddrop = 0
        self.num_softdrop = 0
        self.base_angle = 0.0
        self.hist_rot_angles = []
        self.xy_location_filtered = None
        self.team_provided = False


class FrameData:
    """test_inputs and all_data of preprocess_inputs: locations / 20 (float32), team labels, players."""

    def __init__(self, players, xy):
        self.all_locations = (xy.astype(F32) / F32(20.0)).reshape(-1, 2)
        self.all_players = players
        self.team_labels = np.array([1.0 if "H" in p else 0.0 for p in players], dtype=F32).reshape(-1, 1)


class Registration:
    """The result of run_registration that the frame loop and the tracker use. xy_residual is float32 in the notebook,
    or float64 after low-confidence boxes were added; it is held as float64 with that flag."""

    final_assignment: np.ndarray[int, 1]
    xy_residual: np.ndarray[float, 1]
    residual_f32: bool

    def __init__(self, final_assignment, xy_residual, residual_f32: bool):
        self.final_assignment = final_assignment
        self.xy_residual = xy_residual
        self.residual_f32 = residual_f32

    def log_residual(self):
        if self.residual_f32:
            return np.log(self.xy_residual.astype(F32)).astype(np.float64)
        return np.log(self.xy_residual)


def prelocation(pred_location, ref_idx, notrack_idx, ref_locations, all_locations, l2_reg: float, num_iter: int,
                rot_init: float):
    trans_sources, transmatrix, k, rz, tx, ty = points2points_fitting(ref_locations.astype(F32),
                                                                      pred_location[ref_idx], num_iter, l2_reg,
                                                                      rot_init)
    trans_all = _transform2(transmatrix, pred_location)
    rz_params = np.array([float(rz), 0.05, 500.0], dtype=F32)
    zoom_params = np.array([float(k), 0.05, 20.0], dtype=F32)
    txy_params = np.array([[float(tx), 0.05, 20.0], [float(ty), 0.05, 20.0]], dtype=F32)
    _err, _assigned, _assignments, not_assigned_targets = search_nearest_error(trans_sources, all_locations)
    near_t_not_assigned, _ = get_nearest_distance(trans_all[notrack_idx], not_assigned_targets)
    near_t, near_s = get_nearest_distance(trans_all, all_locations)
    for value in (rz, k, tx, ty):
        if not math.isfinite(float(value)):
            raise ValueError("prelocation diverged")
    return trans_all, rz_params, zoom_params, txy_params, near_t, near_s, near_t_not_assigned


def _helmets(x: Helmets) -> Helmets:
    return x


def _registration(x: Registration) -> Registration:
    return x


class VideoState:
    view: str
    rng: Stream
    tracker: Tracker
    tfh: TeamFeaturesHolder
    params: Params
    start_frame: int
    step: str
    register_seconds: float
    total_seconds: float
    previous_helmets: Optional[Helmets]
    previous_label: Optional[List[str]]
    previous_result: Optional[Registration]
    frames: List[int]
    pre_reassign: Dict[int, List[str]]

    def __init__(self, view: str, seed: int = 111):
        self.view = view
        self.rng = Stream(seed)
        self.tracker = Tracker(0.3)
        self.tfh = TeamFeaturesHolder(128, 100)
        self.params = Params()
        self.start_frame = 1
        self.step = ""  # the step of add_frame that runs (for error messages)
        self.register_seconds = 0.0  # time in _register (ICP and the code around it)
        self.total_seconds = 0.0  # time in add_frame and finish
        self.previous_helmets = None
        self.previous_label = None
        self.previous_result = None
        self.frames = []
        self.pre_reassign = {}  # frame -> labels before the reassignment

    # --- run_mapping_ensemble, after the models
    def _map(self, helmets: Helmets, simmat):
        binary = self.tfh.predict(helmets.feat)
        if binary is not None:
            self.params.team_provided = True
            helmets.team_pred = binary
            helmets.team_f32 = False
        else:
            helmets.team_pred = similarity_matrix_to_team(simmat).astype(np.float64)
            helmets.team_f32 = True
            self.params.team_provided = False

    # --- preprocess_registration
    def _preprocess(self, helmets: Helmets, data: FrameData, frame: int):
        p = self.params
        high_iou = self.tracker.precheck_iou(helmets.tlbr(), 0.3)
        helmets.conf[high_iou] += F32(0.1)
        found, ref_idx, notrack_idx, ref_locations = self.tracker.precheck_and_get_location(helmets.tlbr())
        p.random = None
        if p.lost_track_frame > 2:
            p.determined = None
        use_provided = False
        ones3 = np.ones(3, dtype=F32)
        if (frame - self.start_frame) < 5 or not p.side_fixed:
            use_provided = False
            p.random = IcpParams(False, True, ones3, ones3, np.ones((2, 3), dtype=F32))
        ref_found = found
        if (frame - self.start_frame) >= 5:
            last = np.array(p.hist_rot_angles[len(p.hist_rot_angles) - 5:], dtype=F32)
            if np.std(last) < 0.075:
                mean_angle = float(np.mean(last))
                half = math.pi / 2
                if self.view == "Endzone":
                    if half - 0.65 < mean_angle < half + 0.65 or -half - 0.65 < mean_angle < -half + 0.65:
                        p.side_fixed = True
                        p.base_angle = mean_angle
                else:
                    if math.pi - 0.65 < mean_angle < math.pi + 0.65 or -0.65 < mean_angle < 0.65:
                        p.side_fixed = True
                        p.base_angle = mean_angle
            if p.side_fixed:
                use_provided = True
                xy = _vec32(p.xy_location_filtered)
                p.random = IcpParams(True, True, np.array([0.0, 0.5, 5.0], dtype=F32),
                                     np.array([p.base_angle, 0.20, 100.0], dtype=F32),
                                     np.array([[float(xy[0]), 0.10, 5.0], [float(xy[1]), 0.10, 5.0]], dtype=F32))
            if found and use_provided:
                backup = helmets.take(ref_idx)
                pred_location = helmets.loc.astype(F32)
                success = False
                attempts = [(50, 0.1, p.base_angle), (500, 1.0, p.base_angle), (500, 5.0, 0.0)]
                for attempt in attempts:
                    try:
                        located = prelocation(pred_location, ref_idx, notrack_idx, ref_locations, data.all_locations,
                                              attempt[1], attempt[0], attempt[2])
                        success = True
                        break
                    except ValueError:
                        success = False
                if not success:
                    ref_found = False
                else:
                    trans_all, rz_params, zoom_params, txy_params, near_t, near_s, near_t_na = located
                    in_x = (trans_all[:, 0] > F32(0.05)) & (trans_all[:, 0] < F32(120.0 / 20.0 - 0.05))
                    in_y = (trans_all[:, 1] > F32(0.05)) & (trans_all[:, 1] < F32(53.3 / 20.0 - 0.05))
                    in_field = (in_x & in_y) | (near_t < F32(0.10 ** 2))
                    ok = in_field & (near_t < F32(0.25 ** 2))
                    if len(notrack_idx) > 0:
                        mask = np.ones(len(helmets), dtype=bool)
                        mask[notrack_idx] = near_t_na < F32(0.25 ** 2)
                        ok = ok & mask
                    helmets = helmets.take(ok)
                    if len(helmets) > 1:
                        p.determined = IcpParams(True, False, zoom_params, rz_params, txy_params)
                        p.lost_track_frame = 0
                    else:
                        helmets = backup
        if not ref_found:
            p.lost_track_frame += 1
        num_detect = len(helmets)
        min_thresh = min(0.2, float(helmets.conf[min(2, num_detect) - 1]))
        low = helmets.take(helmets.conf < F32(min_thresh))
        helmets = helmets.take(helmets.conf >= F32(min_thresh))
        num_players = len(data.all_players)
        if num_players < len(helmets):
            low = helmets.take(np.arange(num_players, len(helmets))).concat(low)
            helmets = helmets.take(np.arange(num_players))
        p.num_harddrop = 0
        p.num_softdrop = 0
        p.conf_threshold = 0.4
        return helmets, low

    # --- run_registration
    def _register(self, helmets: Helmets, low: Helmets, data: FrameData):
        p = self.params
        pred_location = helmets.loc.astype(F32)
        pred_team = helmets.team_pred.astype(F32).reshape(-1, 1)
        confidence = helmets.conf.astype(F32)
        cost = np.zeros((len(helmets), len(data.all_locations)), dtype=F32)
        sideline = self.view == "Sideline"
        if p.determined is None:
            inputs = make_icp_inputs(self.rng, data.all_locations, pred_location, confidence, data.team_labels,
                                     pred_team, 100, sideline, p.team_provided, p.random, p.conf_threshold)
        else:
            num_try_r, num_try = (40, 20) if p.team_provided else (60, 30)
            inputs_r = make_icp_inputs(self.rng, data.all_locations, pred_location, confidence, data.team_labels,
                                       pred_team, num_try_r, sideline, p.team_provided, p.random, p.conf_threshold)
            inputs = make_icp_inputs(self.rng, data.all_locations, pred_location, confidence, data.team_labels,
                                     pred_team, num_try, sideline, p.team_provided, p.determined, p.conf_threshold)
            inputs = inputs.concat(inputs_r)
        result = random_icp_fitting(inputs, cost, 8, p.num_harddrop, p.num_softdrop)
        assigned_mask = result.source_selection.astype(bool)
        trans_sources = result.trans_sources[assigned_mask]
        team_finally = trans_sources[:, 2]
        before = pred_team[assigned_mask].reshape(-1)
        team_sign = 1.0 if int(np.argmax(before)) == int(np.argmax(team_finally)) else -1.0
        team_w = 0.1
        assignment = result.final_assignment.astype(np.int64)
        labels = [data.all_players[int(a)] for a in assignment]
        xy_residual = result.residual_xy.reshape(-1).astype(np.float64)
        residual_f32 = True
        self.tfh.add(team_finally / F32(team_w), data.team_labels.reshape(-1)[assignment], helmets.feat)
        num_players = len(data.all_players)
        if len(helmets) < num_players:
            used = set()
            for a in assignment:
                used.add(int(a))
            remain_idx = np.array([t for t in range(num_players) if t not in used], dtype=np.int64)
            targets = data.all_locations[remain_idx]
            targets_team = F32(team_w) * data.team_labels[remain_idx]
            sources_xy = _transform2(result.trans_matrix, low.loc.astype(F32))
            if low.team_f32:  # float32 column: the arithmetic and the distances stay float32
                team32 = F32(team_w) * low.team_pred.astype(F32)
                if team_sign != 1.0:
                    team32 = F32(team_w) - team32
                sources64 = np.concatenate([sources_xy, team32.reshape(-1, 1)], axis=-1).astype(np.float64)
                targets64 = np.concatenate([targets, targets_team.reshape(-1, 1)], axis=-1).astype(np.float64)
                diff32 = (sources64[:, None, :] - targets64[None, :, :]).astype(F32)
                distmat = np.sum(diff32 * diff32, axis=-1).astype(np.float64)
            else:
                sources_team = team_w * low.team_pred
                if team_sign != 1.0:
                    sources_team = team_w - sources_team
                sources64 = np.concatenate([sources_xy.astype(np.float64), sources_team.reshape(-1, 1)], axis=-1)
                targets64 = np.concatenate([targets, targets_team.reshape(-1, 1)], axis=-1).astype(np.float64)
                diff = sources64[:, None, :] - targets64[None, :, :]
                distmat = np.sum(diff * diff, axis=-1)
            thresh = min(0.12 ** 2, float(np.max(xy_residual)))
            distmat_conf = distmat + (low.conf < F32(0.1)).reshape(-1, 1).astype(np.float64) * 100
            idx_s_list = list(range(distmat.shape[0]))
            idx_t_list = list(range(distmat.shape[1]))
            pred_add: List[int] = []
            assigned_add: List[int] = []
            residual_add: List[float] = []
            from_high_conf = True
            while True:
                num_s, num_t = distmat.shape[0], distmat.shape[1]
                if num_s == 0 or num_t == 0:
                    break
                mat = distmat_conf if from_high_conf else distmat
                flat = int(np.argmin(mat))
                idx_s, idx_t = flat // num_t, flat % num_t
                min_value = float(mat[idx_s, idx_t])
                if min_value > 100.0:
                    from_high_conf = False
                    continue
                if min_value > thresh:
                    break
                pred_add.append(idx_s_list[idx_s])
                assigned_add.append(idx_t_list[idx_t])
                residual_add.append(min_value)
                distmat = np.delete(np.delete(distmat, idx_s, axis=0), idx_t, axis=1)
                distmat_conf = np.delete(np.delete(distmat_conf, idx_s, axis=0), idx_t, axis=1)
                del idx_s_list[idx_s]
                del idx_t_list[idx_t]
            if len(pred_add) > 0:
                helmets = helmets.concat(low.take(np.array(pred_add, dtype=np.int64)))
                added = remain_idx[np.array(assigned_add, dtype=np.int64)]
                assignment = np.concatenate([assignment, added])
                labels = labels + [data.all_players[int(a)] for a in added]
                xy_residual = np.concatenate([xy_residual, np.array(residual_add)])
                residual_f32 = False
        p.hist_rot_angles.append(result.rz)
        mean_xy = np.mean(trans_sources[:, :2], axis=0)
        if p.xy_location_filtered is None:
            p.xy_location_filtered = mean_xy
        else:
            p.xy_location_filtered = _vec32(p.xy_location_filtered) * F32(0.9) + mean_xy * F32(0.1)
        return Registration(assignment, xy_residual, residual_f32), labels, helmets

    # --- the frame loop of test_predict_ensemble_batch (one detector, one map model)
    def add_frame(self, frame: int, helmets: Helmets, simmat, players, xy):
        started = time.time()
        self._add_frame(frame, helmets, simmat, players, xy)
        self.total_seconds += time.time() - started

    def _add_frame(self, frame: int, helmets: Helmets, simmat, players, xy):
        data = FrameData(players, xy)
        self.step = "map"
        if len(helmets) > 0:
            self._map(helmets, simmat)
        self.step = "preprocess"
        if len(helmets) >= 2:
            helmets, low = self._preprocess(helmets, data, frame)
        if len(helmets) < 2:
            if self.previous_helmets is None:
                raise ValueError("fewer than 2 helmets and no previous frame")
            result = _registration(self.previous_result)
            helmets = _helmets(self.previous_helmets)
            labels = _names(self.previous_label)
            self.params.hist_rot_angles.append(self.params.base_angle)
            high_iou = self.tracker.precheck_iou(helmets.tlbr(), 0.3)
            helmets.conf[high_iou] += F32(0.1)
        else:
            self.step = "register"
            registering = time.time()
            try:
                result, labels, helmets = self._register(helmets, low, data)
            except ValueError:
                if self.params.random is not None:
                    self.params.random.zoom_params = self.params.random.zoom_params * np.array([1.0, 1.0, 10.0],
                                                                                              dtype=F32)
                result, labels, helmets = self._register(helmets, low, data)
            self.register_seconds += time.time() - registering
        self.pre_reassign[frame] = labels
        self.step = "tracker"
        log_residual = result.log_residual()
        self.tracker.predict_and_add(frame, labels, helmets.tlbr(), data.all_locations[result.final_assignment],
                                     log_residual, helmets.feat, -log_residual, helmets.conf)
        self.frames.append(frame)
        self.previous_helmets = helmets.copy()
        self.previous_label = list(labels)
        self.previous_result = result

    def finish(self):
        """The submission rows (frame, left, width, top, height, label) after the reassignment, as the notebook: rounded
        half to even, without repeated boxes in a frame."""
        started = time.time()
        rows = []
        for frame in range(self.start_frame, self.frames[-1] + 1):  # from frame 1 for a whole video
            boxes, labels = self.tracker.reassign(frame)
            seen = set()
            for i in range(len(boxes)):
                b = boxes[i]
                top = float(b[0])
                left = float(b[1])
                height = float(b[2] - b[0])
                width = float(b[3] - b[1])
                key = (int(np.rint(left)), int(np.rint(width)), int(np.rint(top)), int(np.rint(height)))
                if key in seen:
                    continue
                seen.add(key)
                rows.append((frame, key[0], key[1], key[2], key[3], labels[i]))
        self.total_seconds += time.time() - started
        return rows


# ------------------------------------------------------------------------------------------------------------ ensemble
def wbf_hangarian(list_boxes: List[np.ndarray[np.float32, 2]], list_scores: List[np.ndarray[np.float32, 1]],
                  list_others: List[np.ndarray[float, 2]], iou_thresh: float):
    """wbf_hangarian of Tracker.py, mode "average", equal model weights: fuses the boxes of the models in model order
    (the Hungarian matching on IoU against the boxes fused so far). Returns boxes (float32 [K, 4]), confidences [K] and
    the fused rows of `others` (float64 [K, L]).
    His code ran with NumPy 1 (value-based casting): a float64 scalar with a float32 array computes in float32, so the boxes
    stay float32 and their arithmetic is float32. The confidences are a float32 array until the first box is appended
    (np.append with a float64 value makes it float64); `conf_f32` tracks that."""
    n = len(list_boxes)
    weight = 1.0 / float(n)  # np.ones(n) / np.sum(np.ones(n))
    w32 = F32(weight)
    fusion_boxes = list_boxes[0].copy()
    conf = (list_scores[0] * w32).astype(np.float64)
    conf_f32 = True
    others = list_others[0] * weight
    for m in range(1, n):
        boxes = list_boxes[m]
        scores = list_scores[m]
        other = list_others[m]
        num_b1 = boxes.shape[0]
        ious = iou_matrix(fusion_boxes, boxes)
        b0_idx, b1_idx = _lsa_max(ious)
        assigned = set()
        for j in range(len(b1_idx)):
            assigned.add(int(b1_idx[j]))
        appended_boxes = []
        appended_conf = []
        appended_others = []
        for j in range(len(b0_idx)):
            argmax = int(b0_idx[j])
            k = int(b1_idx[j])
            add_score = float(scores[k]) * weight
            if float(ious[argmax, k]) > iou_thresh:
                f_conf = float(conf[argmax])
                new_conf = f_conf + add_score
                new_box = ((fusion_boxes[argmax] * F32(f_conf)) + (boxes[k] * F32(add_score))) / F32(new_conf)
                fusion_boxes[argmax] = new_box
                conf[argmax] = float(F32(new_conf)) if conf_f32 else new_conf
                others[argmax] = others[argmax] + other[k] * weight
            else:
                appended_boxes.append(boxes[k])
                appended_conf.append(add_score)
                appended_others.append(other[k] * weight)
                conf_f32 = False  # from here on his confidences are float64
        for k in range(num_b1):  # the boxes without a partner, in increasing index (his set difference)
            if k not in assigned:
                appended_boxes.append(boxes[k])
                appended_conf.append(float(scores[k]) * weight)
                appended_others.append(other[k] * weight)
        if len(appended_boxes) > 0:
            # His code appends one box at a time; the boxes above the threshold only change rows that existed before
            # this model, so appending after the loop gives the same rows in the same order.
            fusion_boxes = np.concatenate([fusion_boxes, np.stack(appended_boxes).astype(np.float32)], axis=0)
            conf = np.concatenate([conf, np.array(appended_conf, dtype=np.float64)])
            conf_f32 = False
            others = np.concatenate([others, np.stack(appended_others)], axis=0)
    return fusion_boxes, conf, others


def ensemble_reassign(trackers: List[Tracker], frame: int, wbf_iou: float = 0.45):
    """wbf_ensemble_reassign_player_label of Tracker.py: the vote of each tracker for the boxes of the frame, the boxes of
    all trackers fused by wbf_hangarian with the votes, then the Hungarian assignment of labels to the fused boxes.
    Returns (boxes, labels) of the boxes with a non-zero vote."""
    all_labels = []
    seen = set()
    votes = []
    for trk in trackers:
        labels, scores = trk.player_scores(frame)
        for label in labels:
            if label not in seen:
                seen.add(label)
                all_labels.append(label)
        votes.append(scores)
    list_boxes = []
    list_scores = []
    list_others = []
    for i in range(len(trackers)):
        trk = trackers[i]
        num_box = len(trk.box_to_id[frame])
        matrix = np.zeros((num_box, len(all_labels)))
        for j in range(len(all_labels)):
            if all_labels[j] in votes[i]:
                matrix[:, j] = votes[i][all_labels[j]]
        list_boxes.append(trk.box_history[frame])
        list_scores.append(trk.box_history_conf[frame])
        list_others.append(matrix)
    out_boxes = []
    out_labels = []
    if len(all_labels) == 0:
        return out_boxes, out_labels
    boxes, _, cost = wbf_hangarian(list_boxes, list_scores, list_others, wbf_iou)
    pred_idx, players_idx = _lsa_max(cost)
    for i in range(len(pred_idx)):
        if cost[pred_idx[i], players_idx[i]] != 0:
            out_boxes.append(boxes[pred_idx[i]])
            out_labels.append(all_labels[players_idx[i]])
    return out_boxes, out_labels


class EnsembleState:
    """The ensemble of test_predict_ensemble_batch: one VideoState (mapping, registration, tracker) per detector, fed with
    that detector's helmets, frame by frame and detector by detector as his loop; the states share one random stream
    (TensorFlow's global generator in his code). finish() fuses the trackers per frame (ensemble_reassign). With one
    detector it is VideoState."""

    view: str
    states: List[VideoState]

    def __init__(self, view: str, count: int, seed: int = 111):
        self.view = view
        self.states = [VideoState(view, seed) for _ in range(count)]
        for i in range(1, count):
            self.states[i].rng = self.states[0].rng

    def set_start_frame(self, frame: int):
        for state in self.states:
            state.start_frame = frame

    def add_frame(self, frame: int, helmets: List[Helmets], simmats, players, xy):
        for i in range(len(self.states)):
            state = self.states[i]
            try:
                state.add_frame(frame, helmets[i], simmats[i], list(players), xy.copy())
            except ValueError as error:
                raise ValueError(f"detector {i}, step {state.step} / {state.tracker.step}: {error}")
            except IndexError as error:
                raise IndexError(f"detector {i}, step {state.step} / {state.tracker.step}: {error}")

    def finish(self):
        """The submission rows (frame, left, width, top, height, label), as VideoState.finish."""
        if len(self.states) == 1:
            return self.states[0].finish()
        first = self.states[0]
        trackers = [state.tracker for state in self.states]
        rows = []
        for frame in range(first.start_frame, first.frames[-1] + 1):
            try:
                boxes, labels = ensemble_reassign(trackers, frame)
            except ValueError as error:
                raise ValueError(f"fusion of frame {frame}: {error}")
            seen = set()
            for i in range(len(boxes)):
                b = boxes[i]
                top = float(b[0])
                left = float(b[1])
                height = float(b[2] - b[0])
                width = float(b[3] - b[1])
                key = (int(np.rint(left)), int(np.rint(width)), int(np.rint(top)), int(np.rint(height)))
                if key in seen:
                    continue
                seen.add(key)
                rows.append((frame, key[0], key[1], key[2], key[3], labels[i]))
        return rows
