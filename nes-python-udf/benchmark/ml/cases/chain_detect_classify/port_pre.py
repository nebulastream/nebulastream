# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=hustvl/yolos-tiny level=port stage=pre
# Same file as cases/vision_yolos/port_pre.py (stage 1 of the chain: the input of model A).
# The steps of YolosImageProcessor (preprocessor_config.json: bilinear, rescale 1/255, ImageNet mean and std) at the fixed
# size 512x512 of the verbatim level, with numpy: Pillow's resize (lib/pil_resample.py, a translation of Pillow's
# Resample.c), rescale, normalize, channels first. Padding does nothing at a fixed size.
import base64

import numpy as np

from pil_resample import BILINEAR, resize

HEIGHT = 512
WIDTH = 512
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
IMAGE_STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def pre(width, height, data):
    pixels = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    image = resize(pixels, WIDTH, HEIGHT, BILINEAR)
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    return image.transpose(2, 0, 1).tobytes()
