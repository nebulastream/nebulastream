# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=hustvl/yolos-tiny level=verbatim stage=pre
# Source: model card (https://huggingface.co/hustvl/yolos-tiny), "How to use":
#   image_processor = YolosImageProcessor.from_pretrained("hustvl/yolos-tiny")
#   inputs = image_processor(images=image, return_tensors="pt")
# In transformers 5, YolosImageProcessor is the torchvision backend: resize (bilinear, antialiased, on uint8), rescale 1/255
# and normalize (ImageNet mean, std; fused), pad to the largest image of the batch.
# Wrapper: NES needs a fixed input shape, but the processor's default size (shorter side 512, longer side at most 1333)
# depends on the aspect ratio. The image is resized to 512x512 instead (size= argument), so the boxes, which the model
# predicts relative to its input, map to the original image with the same target_sizes. The input is raw RGB pixels
# (width, height, base64), the result is pixel_values [1, 3, 512, 512] as float32 bytes. The stock export keeps the
# fixed size: two dynamic dimensions (height and width) are more than NES's one dynamic dimension per input.
import base64

from PIL import Image
from transformers import YolosImageProcessor

image_processor = YolosImageProcessor.from_pretrained("hustvl/yolos-tiny")

SIZE = {"height": 512, "width": 512}  # Wrapper


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = image_processor(images=image, size=SIZE, return_tensors="pt")  # Wrapper: size=SIZE
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
