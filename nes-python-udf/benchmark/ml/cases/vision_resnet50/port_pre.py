# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=microsoft/resnet-50 level=port stage=pre
# The steps of ConvNextImageProcessor (preprocessor_config.json: shortest edge 224, crop_pct 0.875, bicubic, rescale
# 1/255, ImageNet mean and std) with numpy: Pillow's resize of the shorter side to int(224 / 0.875) = 256
# (lib/pil_resample.py, a translation of Pillow's Resample.c), center crop 224, rescale, normalize, channels first.
import base64

import numpy as np

from pil_resample import BICUBIC, resize

SHORTEST_EDGE = 224
CROP_PCT = 0.875
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
IMAGE_STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def pre(width, height, data):
    image = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    # Resize: the shorter side to shortest_edge / crop_pct, the longer side in proportion (truncated).
    resize_shortest_edge = int(SHORTEST_EDGE / CROP_PCT)
    if width <= height:
        new_width, new_height = resize_shortest_edge, int(resize_shortest_edge * height / width)
    else:
        new_width, new_height = int(resize_shortest_edge * width / height), resize_shortest_edge
    image = resize(image, new_width, new_height, BICUBIC)
    # Center crop to (shortest_edge, shortest_edge)
    top = (new_height - SHORTEST_EDGE) // 2
    left = (new_width - SHORTEST_EDGE) // 2
    image = image[top:top + SHORTEST_EDGE, left:left + SHORTEST_EDGE, :]
    # Rescale, normalize
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    return image.transpose(2, 0, 1).tobytes()
