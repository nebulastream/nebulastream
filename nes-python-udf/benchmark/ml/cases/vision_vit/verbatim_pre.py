# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google/vit-base-patch16-224 level=verbatim stage=pre
# Source: model card (https://huggingface.co/google/vit-base-patch16-224), "How to use":
#   processor = ViTImageProcessor.from_pretrained('google/vit-base-patch16-224')
#   inputs = processor(images=image, return_tensors="pt")
# In transformers 5, ViTImageProcessor is the torchvision backend: resize to 224x224 (bilinear, antialiased, on uint8),
# then (x - 127.5) / 127.5 in float32 (rescale 1/255 and normalize with mean = std = 0.5, fused).
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 224, 224] as float32 bytes.
import base64

from PIL import Image
from transformers import ViTImageProcessor

processor = ViTImageProcessor.from_pretrained('google/vit-base-patch16-224')


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, return_tensors="pt")
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
