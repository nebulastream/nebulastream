# torchvision's resize of uint8 images on the CPU (tvF.resize(image, size, BILINEAR or BICUBIC, antialias=True), the
# resize of transformers 5's image processors) in Python and numpy.
#
# Written for the NES ML suite (not copied code). PyTorch's uint8 kernel (aten/src/ATen/native/cpu/UpSampleKernel.cpp and
# UpSampleKernelAVXAntialias.h, upsample_avx_bilinear_bicubic_uint8) is a port of Pillow's Resample.c: the same filter
# support, the same bicubic filter (a = -0.5), integer weights, a horizontal pass rounded to uint8, then a vertical pass.
# Two differences to Pillow (lib/pil_resample.py):
# - The weights are int16: per pass, the number of fraction bits is the largest (below 22) with which the largest weight
#   still fits in 15 bits. Pillow always uses 22 bits. The results differ by up to 2 levels for bicubic.
# - The horizontal pass is always first (Pillow 11 does the vertical pass first if the height shrinks much more).
# The pixel values are equal to torchvision's on the test images of the ML suite (bilinear and bicubic, larger and
# smaller).
import math

import numpy as np

from pil_resample import BICUBIC, BILINEAR, _filter

MAX_PRECISION_BITS = 22


def _coefficients(in_size, out_size, resample):
    """Per output pixel the first input pixel and the int16 weights, and the number of fraction bits of the weights."""
    support = 2.0 if resample == BICUBIC else 1.0
    scale = in_size / out_size
    filterscale = scale
    if filterscale < 1.0:
        filterscale = 1.0
    support = support * filterscale
    ksize = int(math.ceil(support)) * 2 + 1
    first = np.zeros(out_size, dtype=np.int64)
    normalized = np.zeros((out_size, ksize), dtype=np.float64)
    for xx in range(out_size):
        center = (xx + 0.5) * scale
        ss = 1.0 / filterscale
        xmin = int(center - support + 0.5)
        if xmin < 0:
            xmin = 0
        xmax = int(center + support + 0.5)
        if xmax > in_size:
            xmax = in_size
        xmax -= xmin
        k = [_filter(resample, (x + xmin - center + 0.5) * ss) for x in range(xmax)]
        ww = 0.0
        for w in k:
            ww += w
        for x in range(xmax):
            normalized[xx, x] = k[x] / ww if ww != 0.0 else k[x]
        first[xx] = xmin
    largest = float(normalized.max())
    precision = 0
    while precision < MAX_PRECISION_BITS - 1 and int(0.5 + largest * (1 << (precision + 1))) < (1 << 15):
        precision += 1
    weights = np.zeros((out_size, ksize), dtype=np.int64)
    for xx in range(out_size):
        for x in range(ksize):
            w = float(normalized[xx, x])
            weights[xx, x] = int(-0.5 + w * (1 << precision)) if w < 0.0 else int(0.5 + w * (1 << precision))
    return first, weights, precision


def _resample_axis(image, out_size, resample, axis):
    """Resamples an int64 (height, width, channels) image along axis 1 (horizontal) or 0 (vertical), rounded to uint8."""
    in_size = image.shape[axis]
    first, weights, precision = _coefficients(in_size, out_size, resample)
    if axis == 1:
        shape = (image.shape[0], out_size, image.shape[2])
    else:
        shape = (out_size, image.shape[1], image.shape[2])
    acc = np.full(shape, 1 << (precision - 1), dtype=np.int64)
    for j in range(weights.shape[1]):
        index = np.minimum(first + j, in_size - 1)  # taps after the last one have weight 0
        if axis == 1:
            acc += image[:, index, :] * weights[:, j][None, :, None]
        else:
            acc += image[index, :, :] * weights[:, j][:, None, None]
    return np.clip(acc >> precision, 0, 255)


def resize(image, width, height, resample):
    """tvF.resize of a uint8 (height, width, channels) array to (height, width), antialiased, as uint8."""
    out = image.astype(np.int64)
    if image.shape[1] != width:
        out = _resample_axis(out, width, resample, 1)
    if image.shape[0] != height:
        out = _resample_axis(out, height, resample, 0)
    return out.astype(np.uint8)
