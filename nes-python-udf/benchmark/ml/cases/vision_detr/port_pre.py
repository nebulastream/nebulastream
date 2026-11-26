# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=facebook/detr-resnet-50 level=port stage=pre
# The steps of DetrImageProcessor (preprocessor_config.json: bilinear, rescale 1/255, ImageNet mean and std) at the
# fixed size of the verbatim level, with numpy: resize to fit into 800x800 with the aspect ratio kept (torchvision's
# uint8 resize, lib/torchvision_resample.py), rescale, normalize, channels first, pad with zeros at the bottom and right
# to 800x800; mask() gives the pixel mask (1 for image pixels, 0 for padding) of the same resize as int64.
import base64

import numpy as np

from torchvision_resample import BILINEAR, resize

SIZE = 800
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
IMAGE_STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def resized_size(width, height):
    """The largest size that fits into SIZE x SIZE with the aspect ratio kept (truncated)."""
    scale = min(SIZE / height, SIZE / width)
    return int(width * scale), int(height * scale)


def pre(width, height, data):
    pixels = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    new_width, new_height = resized_size(width, height)
    image = resize(pixels, new_width, new_height, BILINEAR)
    # Rescale, normalize
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    # Pad
    tensor = np.zeros((3, SIZE, SIZE), dtype=np.float32)
    tensor[:, :new_height, :new_width] = image.transpose(2, 0, 1)
    return tensor.tobytes()


def mask(width, height, data):
    """The pixel mask depends only on the size of the image (data is not read)."""
    new_width, new_height = resized_size(width, height)
    pixel_mask = np.zeros((SIZE, SIZE), dtype=np.int64)
    pixel_mask[:new_height, :new_width] = 1
    return pixel_mask.tobytes()
