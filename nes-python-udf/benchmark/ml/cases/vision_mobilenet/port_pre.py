# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=timm/mobilenetv3_small_100.lamb_in1k level=port stage=pre
# The eval transforms of timm's create_transform for the model's data config (input 224, crop_pct 0.875, bicubic, ImageNet
# mean and std) with numpy: torchvision's Resize(256) of the shorter side with Pillow's resize (lib/pil_resample.py, a
# translation of Pillow's Resample.c), CenterCrop(224), ToTensor (/ 255), Normalize, channels first.
import base64
import math

import numpy as np

from pil_resample import BICUBIC, resize

INPUT_SIZE = 224
CROP_PCT = 0.875
MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def pre(width, height, data):
    img = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    # Resize: the shorter side to scale_size, the longer side in proportion (truncated), as torchvision does.
    scale_size = math.floor(INPUT_SIZE / CROP_PCT)
    if width <= height:
        new_width, new_height = scale_size, int(scale_size * height / width)
    else:
        new_width, new_height = int(scale_size * width / height), scale_size
    img = resize(img, new_width, new_height, BICUBIC)
    # CenterCrop
    top = int(round((new_height - INPUT_SIZE) / 2.0))
    left = int(round((new_width - INPUT_SIZE) / 2.0))
    img = img[top:top + INPUT_SIZE, left:left + INPUT_SIZE, :]
    # ToTensor, Normalize
    x = img.astype(np.float32) / np.float32(255)
    x = (x - MEAN) / STD
    return x.transpose(2, 0, 1).tobytes()
