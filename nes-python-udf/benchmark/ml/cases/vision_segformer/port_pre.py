# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=nvidia/segformer-b1-finetuned-ade-512-512 level=port stage=pre
# The steps of SegformerImageProcessor (preprocessor_config.json: 512x512, bilinear, rescale 1/255, ImageNet mean and std)
# with numpy: torchvision's uint8 resize (lib/torchvision_resample.py: Pillow's algorithm with int16 weights), rescale,
# normalize, channels first.
import base64

import numpy as np

from torchvision_resample import BILINEAR, resize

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
