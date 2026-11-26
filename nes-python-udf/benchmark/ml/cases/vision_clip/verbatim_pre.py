# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=openai/clip-vit-base-patch32 level=verbatim stage=pre
# Source: model card (https://huggingface.co/openai/clip-vit-base-patch32), "Use with Transformers":
#   processor = CLIPProcessor.from_pretrained("openai/clip-vit-base-patch32")
#   inputs = processor(text=["a photo of a cat", "a photo of a dog"], images=image, return_tensors="pt", padding=True)
# Only the image part: the text of the candidate labels is encoded once (prepare.py, generated/clip_zero_shot.py).
# In transformers 5, the image processor is CLIPImageProcessor (torchvision backend): resize of the shorter side to 224
# (bicubic, antialiased), center crop 224x224, (x - mean * 255) / (std * 255) in float32 (rescale and normalize, fused).
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 224, 224] as float32 bytes.
import base64

from PIL import Image
from transformers import CLIPProcessor

processor = CLIPProcessor.from_pretrained("openai/clip-vit-base-patch32")


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = processor(images=image, return_tensors="pt")
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
