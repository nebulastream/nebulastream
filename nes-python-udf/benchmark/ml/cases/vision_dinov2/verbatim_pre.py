# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/dinov2-small level=verbatim stage=pre
# Source: model card (https://huggingface.co/facebook/dinov2-small), "How to use":
#   processor = AutoImageProcessor.from_pretrained('facebook/dinov2-small')
#   inputs = processor(images=image, return_tensors="pt")
# In transformers 5, the processor is BitImageProcessor (torchvision backend): resize of the shorter side to 256 (bicubic,
# antialiased, on uint8), center crop 224x224, (x - mean * 255) / (std * 255) in float32 (rescale and normalize, fused;
# ImageNet mean and std).
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 224, 224] as float32 bytes.
import base64

from PIL import Image
from transformers import AutoImageProcessor

processor = AutoImageProcessor.from_pretrained('facebook/dinov2-small')


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, return_tensors="pt")
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
