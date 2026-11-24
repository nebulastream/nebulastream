# Pillow's resampling of 8-bit images (Image.resize with BILINEAR or BICUBIC) in Python and numpy.
#
# Translated (not copied: Pillow implements it in C) from Pillow's src/libImaging/Resample.c, functions
# precompute_coeffs, normalize_coeffs_8bpc, ImagingResampleHorizontal_8bpc, ImagingResampleVertical_8bpc, ImagingResample.
# Pillow license (MIT-CMU / HPND):
#   Copyright (c) 1997-2011 by Secret Labs AB; Copyright (c) 1995-2011 by Fredrik Lundh and contributors;
#   Copyright (c) 2010 by Jeffrey A. Clark and contributors.
#   Permission to use, copy, modify and distribute this software and its documentation for any purpose and without fee is
#   hereby granted, provided that the above copyright notice appears in all copies, and that both that copyright notice
#   and this permission notice appear in supporting documentation, and that the name of Secret Labs AB or the author not
#   be used in advertising or publicity pertaining to distribution of the software without specific, written prior
#   permission. SECRET LABS AB AND THE AUTHOR DISCLAIMS ALL WARRANTIES WITH REGARD TO THIS SOFTWARE.
#
# Like Pillow, the filter is scaled by the reduction factor when the image gets smaller (antialiasing), the weights are
# fixed-point integers with 22 fraction bits, and the image is resampled horizontally, rounded to uint8, then vertically.
import math

import numpy as np

PRECISION_BITS = 32 - 8 - 2

BILINEAR = 2
BICUBIC = 3


def _bilinear(x):
    if x < 0.0:
        x = -x
    if x < 1.0:
        return 1.0 - x
    return 0.0


def _bicubic(x):
    a = -0.5
    if x < 0.0:
        x = -x
    if x < 1.0:
        return ((a + 2.0) * x - (a + 3.0)) * x * x + 1.0
    if x < 2.0:
        return (((x - 5.0) * x + 8.0) * x - 4.0) * a
    return 0.0


def _filter(resample, x):
    if resample == BICUBIC:
        return _bicubic(x)
    return _bilinear(x)


def _coefficients(in_size, out_size, resample):
    """precompute_coeffs + normalize_coeffs_8bpc: per output pixel the first input pixel and the integer weights."""
    support = 2.0 if resample == BICUBIC else 1.0
    scale = in_size / out_size
    filterscale = scale
    if filterscale < 1.0:
        filterscale = 1.0
    support = support * filterscale
    ksize = int(math.ceil(support)) * 2 + 1
    first = np.zeros(out_size, dtype=np.int64)
    weights = np.zeros((out_size, ksize), dtype=np.int64)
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
            w = k[x] / ww if ww != 0.0 else k[x]
            weights[xx, x] = int(-0.5 + w * (1 << PRECISION_BITS)) if w < 0.0 else int(0.5 + w * (1 << PRECISION_BITS))
        first[xx] = xmin
    return first, weights


def _resample_axis(image, out_size, resample, axis):
    """Resamples an int64 (height, width, channels) image along axis 1 (horizontal) or 0 (vertical), rounded to uint8."""
    in_size = image.shape[axis]
    first, weights = _coefficients(in_size, out_size, resample)
    # NES: Codon: np.full(tuple(list(image.shape))) fails (a tuple of a list is no static shape); the shape is spelled out.
    if axis == 1:
        shape = (image.shape[0], out_size, image.shape[2])
    else:
        shape = (out_size, image.shape[1], image.shape[2])
    acc = np.full(shape, 1 << (PRECISION_BITS - 1), dtype=np.int64)
    for j in range(weights.shape[1]):
        index = np.minimum(first + j, in_size - 1)  # taps after the last one have weight 0
        if axis == 1:
            acc += image[:, index, :] * weights[:, j][None, :, None]
        else:
            acc += image[index, :, :] * weights[:, j][:, None, None]
    return np.clip(acc >> PRECISION_BITS, 0, 255)


def resize(image, width, height, resample):
    """PIL's image.resize((width, height), resample) of a uint8 (height, width, channels) array."""
    out = image.astype(np.int64)
    in_height, in_width = image.shape[0], image.shape[1]
    # Pillow (since 11): if the height is reduced more than twice as much as the width, the vertical pass is first.
    horizontal_first = not (in_height - height > 0 and in_height - height > (in_width - width) * 2)
    if horizontal_first:
        if in_width != width:
            out = _resample_axis(out, width, resample, 1)
        if in_height != height:
            out = _resample_axis(out, height, resample, 0)
    else:
        if in_height != height:
            out = _resample_axis(out, height, resample, 0)
        if in_width != width:
            out = _resample_axis(out, width, resample, 1)
    return out.astype(np.uint8)
