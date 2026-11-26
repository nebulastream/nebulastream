# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/resnet-50 level=verbatim stage=pre
# Source: model card (https://huggingface.co/microsoft/resnet-50), "How to use":
#   processor = AutoImageProcessor.from_pretrained("microsoft/resnet-50")
#   inputs = processor(image, return_tensors="pt")
# In transformers 5, AutoImageProcessor gives ConvNextImageProcessor (torchvision backend): shortest edge 224 < 384, so
# resize of the shorter side to int(224 / crop_pct) = 256 (bicubic, antialiased), center crop 224x224, then
# (x - mean * 255) / (std * 255) in float32 (rescale and normalize with the ImageNet mean and std, fused).
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 224, 224] as float32 bytes.
import base64

from PIL import Image
from transformers import AutoImageProcessor

processor = AutoImageProcessor.from_pretrained("microsoft/resnet-50")


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(image, return_tensors="pt")
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
