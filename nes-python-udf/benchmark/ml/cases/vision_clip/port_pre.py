# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=openai/clip-vit-base-patch32 level=port stage=pre
# The steps of CLIPImageProcessor (preprocessor_config.json: shortest edge 224, bicubic, center crop 224, rescale 1/255,
# normalize with the OpenAI CLIP mean and std) with numpy: Pillow's resize (lib/pil_resample.py, a translation of
# Pillow's Resample.c), center crop, rescale, normalize, channels first.
import base64

import numpy as np

from pil_resample import BICUBIC, resize

SHORTEST_EDGE = 224
CROP_SIZE = 224
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.48145466, 0.4578275, 0.40821073], dtype=np.float32)
IMAGE_STD = np.array([0.26862954, 0.26130258, 0.27577711], dtype=np.float32)


def pre(width, height, data):
    image = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    # Resize: the shorter side to 224, the longer side in proportion (truncated).
    if width <= height:
        new_width, new_height = SHORTEST_EDGE, int(SHORTEST_EDGE * height / width)
    else:
        new_width, new_height = int(SHORTEST_EDGE * width / height), SHORTEST_EDGE
    image = resize(image, new_width, new_height, BICUBIC)
    # Center crop
    top = (new_height - CROP_SIZE) // 2
    left = (new_width - CROP_SIZE) // 2
    image = image[top:top + CROP_SIZE, left:left + CROP_SIZE, :]
    # Rescale, normalize
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    return image.transpose(2, 0, 1).tobytes()
