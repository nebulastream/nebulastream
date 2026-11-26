# torch.nn.functional.interpolate(x, size=(height, width), mode="bilinear" | "bicubic", align_corners=False) of a float32
# (batch, channels, height, width) array, in numpy.
#
# Written for the NES ML suite (not copied code). It follows the arithmetic of PyTorch's CPU kernels
# (aten/src/ATen/native/UpSample.h: area_pixel_compute_scale, area_pixel_compute_source_index, guard_index_and_lambda,
# get_cubic_upsample_coefficients; aten/src/ATen/native/cpu/UpSampleKernel.cpp: the separable weights, the width
# interpolated first, then the height), all in float32:
# - scale = in_size / out_size, source position = scale * (i + 0.5) - 0.5; bilinear clamps it to 0 from below.
# - bilinear: the two neighbors floor(position) and the next one (the last pixel repeats), weights 1 - t and t.
# - bicubic: the four neighbors floor(position) - 1 ... + 2 (clamped to the image), Keys' cubic convolution with
#   A = -0.75 (PyTorch's value; Pillow uses -0.5). No antialiasing (antialias=False is the default of interpolate).
import numpy as np

BILINEAR = 1
BICUBIC = 3
CUBIC_A = -0.75


def _source_positions(in_size, out_size, fused):
    """scale * (i + 0.5) - 0.5 with the float32 scale. PyTorch's bicubic weights round once (a fused multiply-add, the
    same as float64 and then rounded to float32), its bilinear weights round after each operation."""
    scale = np.float32(in_size) / np.float32(out_size)
    if fused:
        return ((np.arange(out_size, dtype=np.float64) + 0.5) * float(scale) - 0.5).astype(np.float32)
    return (np.arange(out_size, dtype=np.float32) + np.float32(0.5)) * scale - np.float32(0.5)


def _bilinear_weights(in_size, out_size):
    """Per tap (2) the input index and the weight of each output index."""
    position = np.maximum(_source_positions(in_size, out_size, False), np.float32(0.0))
    first = np.minimum(np.floor(position).astype(np.int64), in_size - 1)
    t = np.clip(position - first.astype(np.float32), np.float32(0.0), np.float32(1.0))
    second = np.minimum(first + 1, in_size - 1)
    return [first, second], [np.float32(1.0) - t, t]


def _cubic_near(x):
    """Weight of a tap at distance x < 1."""
    a = np.float32(CUBIC_A)
    return ((a + np.float32(2.0)) * x - (a + np.float32(3.0))) * x * x + np.float32(1.0)


def _cubic_far(x):
    """Weight of a tap at distance 1 <= x < 2."""
    a = np.float32(CUBIC_A)
    return ((a * x - np.float32(5.0) * a) * x + np.float32(8.0) * a) * x - np.float32(4.0) * a


def _bicubic_weights(in_size, out_size):
    """Per tap (4) the input index and the weight of each output index."""
    position = _source_positions(in_size, out_size, True)
    base = np.minimum(np.floor(position).astype(np.int64), in_size - 1)
    t = np.clip(position - base.astype(np.float32), np.float32(0.0), np.float32(1.0))
    one = np.float32(1.0)
    weights = [_cubic_far(t + one), _cubic_near(t), _cubic_near(one - t), _cubic_far(one - t + one)]
    indices = [np.clip(base + (j - 1), 0, in_size - 1) for j in range(4)]
    return indices, weights


def _weights(in_size, out_size, mode):
    if mode == BICUBIC:
        return _bicubic_weights(in_size, out_size)
    return _bilinear_weights(in_size, out_size)


def interpolate(x, height, width, mode):
    """F.interpolate(x, size=(height, width), mode=..., align_corners=False) of a float32 (N, C, H, W) array."""
    x_indices, x_weights = _weights(x.shape[3], width, mode)
    y_indices, y_weights = _weights(x.shape[2], height, mode)
    rows = x[:, :, :, x_indices[0]] * x_weights[0]
    for j in range(1, len(x_indices)):
        rows += x[:, :, :, x_indices[j]] * x_weights[j]
    out = rows[:, :, y_indices[0], :] * y_weights[0][:, None]
    for j in range(1, len(y_indices)):
        out += rows[:, :, y_indices[j], :] * y_weights[j][:, None]
    return out
