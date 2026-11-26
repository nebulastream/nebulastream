# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=depth-anything/Depth-Anything-V2-Small-hf level=port stage=pre
# The steps of DPTImageProcessor (preprocessor_config.json: bicubic, rescale 1/255, ImageNet mean and std) at the fixed
# size 518x518 of the verbatim level, with numpy: torchvision's uint8 resize (lib/torchvision_resample.py: Pillow's
# algorithm with int16 weights), rescale, normalize, channels first. 518 is a multiple of 14, so ensure_multiple_of
# changes nothing.
import base64

import numpy as np

from torchvision_resample import BICUBIC, resize

HEIGHT = 518
WIDTH = 518
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
IMAGE_STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def pre(width, height, data):
    pixels = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    image = resize(pixels, WIDTH, HEIGHT, BICUBIC)
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    return image.transpose(2, 0, 1).tobytes()
