# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=depth-anything/Depth-Anything-V2-Small-hf level=verbatim stage=pre
# Source: model card (https://huggingface.co/depth-anything/Depth-Anything-V2-Small-hf), "How to use", model and processor
# classes:
#   image_processor = AutoImageProcessor.from_pretrained("depth-anything/Depth-Anything-V2-Small-hf")
#   inputs = image_processor(images=image, return_tensors="pt")
# In transformers 5, the processor is DPTImageProcessor, the torchvision backend: resize (bicubic, antialiased, on uint8),
# rescale 1/255 and normalize (ImageNet mean, std; fused). Its default size keeps the aspect ratio: the side that changes
# least becomes 518, the other side the nearest multiple of 14 of the scaled length.
# Wrapper: NES needs one fixed input shape. The image is resized to 518x518 (size= and keep_aspect_ratio=False, as in the
# fixed-shape ONNX exports of Depth Anything); the post interpolates the depth back to the image size, so the depth map
# fits the image. The input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 518, 518] as
# float32 bytes.
import base64

from PIL import Image
from transformers import AutoImageProcessor

image_processor = AutoImageProcessor.from_pretrained("depth-anything/Depth-Anything-V2-Small-hf")

SIZE = {"height": 518, "width": 518}  # Wrapper


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = image_processor(images=image, size=SIZE, keep_aspect_ratio=False, return_tensors="pt")  # Wrapper: size=SIZE, keep_aspect_ratio=False
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
