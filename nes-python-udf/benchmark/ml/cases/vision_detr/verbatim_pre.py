# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/detr-resnet-50 level=verbatim stage=pre
# Source: model card (https://huggingface.co/facebook/detr-resnet-50), "How to use":
#   processor = DetrImageProcessor.from_pretrained("facebook/detr-resnet-50", revision="no_timm")
#   inputs = processor(images=image, return_tensors="pt")
# In transformers 5, DetrImageProcessor is the torchvision backend: resize (bilinear, antialiased, on uint8), rescale
# 1/255 and normalize (ImageNet mean, std; fused), pad with zeros at the bottom and right to the largest image of the
# batch, pixel_mask (1 for image pixels, 0 for padding).
# Wrapper: NES needs a fixed input shape, but the processor's default size (shorter side 800, longer side at most 1333)
# depends on the aspect ratio. The image is resized to fit into 800x800 with the aspect ratio kept (size=
# {"max_height", "max_width"}) and padded to 800x800 (pad_size=), so the boxes, which the model predicts relative to the
# image without the padding, map to the original image with the model card's target_sizes. The stock export keeps the
# fixed size: two dynamic dimensions (height and width) are more than NES's one dynamic dimension per input. The model
# inputs are two tensors: pre() gives pixel_values [1, 3, 800, 800] as float32 bytes, mask() gives pixel_mask
# [1, 800, 800] as int64 bytes. The input is raw RGB pixels (width, height, base64).
import base64

import numpy as np
from PIL import Image
from transformers import DetrImageProcessor

processor = DetrImageProcessor.from_pretrained("facebook/detr-resnet-50", revision="no_timm")

SIZE = {"max_height": 800, "max_width": 800}  # Wrapper
PAD_SIZE = {"height": 800, "width": 800}  # Wrapper


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, size=SIZE, pad_size=PAD_SIZE, return_tensors="pt")  # Wrapper: size=, pad_size=
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper


def mask(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, size=SIZE, pad_size=PAD_SIZE, return_tensors="pt")  # Wrapper: size=, pad_size=
    return inputs["pixel_mask"].numpy().astype(np.int64).tobytes()  # Wrapper
