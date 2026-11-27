# /// script
# requires-python = "==3.9.*"
# dependencies = ["tensorflow-cpu==2.10.1", "numpy==1.23.5"]
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M3 experiment: K_mat's ICP iterations (icp_fitting_2d_batch_confdrop_cost of ICP_tf_team_batch.py) as a model,
with Sinkhorn instead of the Hungarian assignment, which a model cannot contain (his code calls SciPy through
tf.numpy_function). Per iteration, for all trials at once: squared distances (x, y, team) between the transformed sources
and the targets; Sinkhorn in the log domain on the distances plus a dustbin row and column (his pad columns: the dustbin
column takes `dustbin` sources at the cost drop_cost, the dustbin row the targets left over); a soft target per source
(the mean of the targets weighted by the plan); his Gauss-Newton step (finite differences, normal equations with his l2
penalty; the 4x4 system solved by an unrolled Cholesky, as OpenVINO has no MatrixSolve) with each source weighted by its
mass on real targets. The final hard assignment and the choice of the trial stay
outside (udfs/kaggle_tracking.py).

Inputs: targets [T, M, 3], sources [T, N, 3], drop_cost [N], dustbin [] (capacity, 0 for none), k, rz, tx, ty [T],
l2_penalty [T, 4, 1], epsilon [] (Sinkhorn temperature, in squared field units / 20^2). Outputs: k, rz, tx, ty after 8
iterations (100 Sinkhorn steps each). Writes a SavedModel directory. Usage: uv run export_sinkhorn_icp.py OUT_DIR"""

import sys

import tensorflow as tf

NUM_ITER = 8
SINKHORN_STEPS = 100


def get_transmatrix(k, rz, tx, ty):
    exp_k = tf.math.exp(k)
    sin = tf.math.sin(rz)
    cos = tf.math.cos(rz)
    mat = tf.stack([[exp_k * cos, -exp_k * sin, exp_k * tx],
                    [exp_k * sin, exp_k * cos, exp_k * ty],
                    [tf.zeros_like(k), tf.zeros_like(k), tf.ones_like(k)]])
    return tf.transpose(mat, [2, 0, 1])


def transform_points(transmatrix, points):
    x, y, team = tf.split(points, 3, axis=-1)
    xyones = tf.concat([x, y, tf.ones_like(x)], axis=-1)
    trans = tf.matmul(xyones, transmatrix, transpose_b=True)[..., :2]
    return tf.concat([trans, team], axis=-1)


def solve_spd4(a, b):
    """x = a^-1 b for symmetric positive definite a [T, 4, 4] and b [T, 4, 1]: Cholesky, unrolled from elementwise ops
    (OpenVINO has no MatrixSolve)."""
    el = [[None] * 4 for _ in range(4)]
    for i in range(4):
        for j in range(i + 1):
            total = a[:, i, j]
            for p in range(j):
                total = total - el[i][p] * el[j][p]
            el[i][j] = tf.sqrt(total) if i == j else total / el[j][j]
    y = []
    for i in range(4):
        total = b[:, i, 0]
        for p in range(i):
            total = total - el[i][p] * y[p]
        y.append(total / el[i][i])
    x = [None] * 4
    for i in range(3, -1, -1):
        total = y[i]
        for p in range(i + 1, 4):
            total = total - el[p][i] * x[p]
        x[i] = total / el[i][i]
    return tf.stack(x, axis=1)[:, :, tf.newaxis]


def sinkhorn_plan(cost, drop_cost, dustbin, epsilon):
    """Transport plan [T, N+1, M+1] between N sources (+ dustbin row) and M targets (+ dustbin column)."""
    batch = tf.shape(cost)[0]
    n = tf.shape(cost)[1]
    m = tf.shape(cost)[2]
    nf = tf.cast(n, tf.float32)
    mf = tf.cast(m, tf.float32)
    column = tf.tile(tf.reshape(drop_cost, [1, -1, 1]), [batch, 1, 1])
    augmented = tf.concat([cost, column], axis=2)
    augmented = tf.concat([augmented, tf.zeros([batch, 1, m + 1])], axis=1)
    tiny = 1e-6
    log_a = tf.math.log(tf.concat([tf.ones([n]), tf.reshape(tf.maximum(mf + dustbin - nf, tiny), [1])], axis=0))
    log_b = tf.math.log(tf.concat([tf.ones([m]), tf.reshape(tf.maximum(dustbin, tiny), [1])], axis=0))
    log_k = -augmented / epsilon
    f = tf.zeros([batch, n + 1])
    g = tf.zeros([batch, m + 1])
    for _ in tf.range(SINKHORN_STEPS):
        f = log_a[tf.newaxis, :] - tf.reduce_logsumexp(log_k + g[:, tf.newaxis, :], axis=2)
        g = log_b[tf.newaxis, :] - tf.reduce_logsumexp(log_k + f[:, :, tf.newaxis], axis=1)
    return tf.exp(log_k + f[:, :, tf.newaxis] + g[:, tf.newaxis, :])


@tf.function(input_signature=[tf.TensorSpec([None, None, 3], tf.float32, name="targets"),
                              tf.TensorSpec([None, None, 3], tf.float32, name="sources"),
                              tf.TensorSpec([None], tf.float32, name="drop_cost"),
                              tf.TensorSpec([], tf.float32, name="dustbin"),
                              tf.TensorSpec([None], tf.float32, name="k"),
                              tf.TensorSpec([None], tf.float32, name="rz"),
                              tf.TensorSpec([None], tf.float32, name="tx"),
                              tf.TensorSpec([None], tf.float32, name="ty"),
                              tf.TensorSpec([None, 4, 1], tf.float32, name="l2_penalty"),
                              tf.TensorSpec([], tf.float32, name="epsilon")])
def icp_sinkhorn(targets, sources, drop_cost, dustbin, k, rz, tx, ty, l2_penalty, epsilon):
    l2_matrix = tf.constant([[[1.0, 0, 0, 0], [0, 1.0, 0, 0], [0, 0, 1.0, 0], [0, 0, 0, 1.0]]]) * l2_penalty
    m = tf.shape(targets)[1]
    n = tf.shape(sources)[1]
    dev = 1e-5
    for _ in range(NUM_ITER):
        original = transform_points(get_transmatrix(k, rz, tx, ty), sources)
        cost = tf.reduce_sum((original[:, :, tf.newaxis, :] - targets[:, tf.newaxis, :, :]) ** 2, axis=-1)
        plan = sinkhorn_plan(cost, drop_cost, dustbin, epsilon)[:, :n, :m]
        mass = tf.reduce_sum(plan, axis=2, keepdims=True)  # [T, N, 1]
        soft_targets = tf.matmul(plan, targets) / tf.maximum(mass, 1e-12)
        d_k = (transform_points(get_transmatrix(k + dev, rz, tx, ty), sources) - original) / dev
        d_rz = (transform_points(get_transmatrix(k, rz + dev, tx, ty), sources) - original) / dev
        d_tx = (transform_points(get_transmatrix(k, rz, tx + dev, ty), sources) - original) / dev
        d_ty = (transform_points(get_transmatrix(k, rz, tx, ty + dev), sources) - original) / dev
        weight = tf.tile(mass, [1, 1, 3])  # each source's rows (x, y, team) weighted by its mass on real targets
        b = tf.reshape((soft_targets - original) * weight, [-1, n * 3, 1])
        a = tf.reshape(tf.stack([d_k, d_rz, d_tx, d_ty], axis=-1), [-1, n * 3, 4])
        a_weighted = a * tf.reshape(weight, [-1, n * 3, 1])
        xtx = tf.matmul(a_weighted, a, transpose_a=True) + l2_matrix
        updates = tf.reshape(solve_spd4(xtx, tf.matmul(a, b, transpose_a=True)), [-1, 4])
        k = k + updates[:, 0]
        rz = rz + updates[:, 1]
        tx = tx + updates[:, 2]
        ty = ty + updates[:, 3]
    return {"k": k, "rz": rz, "tx": tx, "ty": ty}


module = tf.Module()
module.f = icp_sinkhorn
tf.saved_model.save(module, sys.argv[1], signatures={"serving_default": icp_sinkhorn})
print("written", sys.argv[1])
