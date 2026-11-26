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
# image without the padding, map to the original image with the model card's target_sizes. MODEL_INFERENCE has one
# input, so pixel_mask is a 4th channel after the 3 channels of pixel_values (the exported model splits them). The input
# is raw RGB pixels (width, height, base64), the result is [1, 4, 800, 800] as float32 bytes.
import base64

import torch
from PIL import Image
from transformers import DetrImageProcessor

processor = DetrImageProcessor.from_pretrained("facebook/detr-resnet-50", revision="no_timm")

SIZE = {"max_height": 800, "max_width": 800}  # Wrapper
PAD_SIZE = {"height": 800, "width": 800}  # Wrapper


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, size=SIZE, pad_size=PAD_SIZE, return_tensors="pt")  # Wrapper: size=, pad_size=
    tensor = torch.cat([inputs["pixel_values"], inputs["pixel_mask"][:, None].float()], dim=1)  # Wrapper
    return tensor.numpy().tobytes()  # Wrapper
