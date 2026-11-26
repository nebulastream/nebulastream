# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=nvidia/segformer-b1-finetuned-ade-512-512 level=verbatim stage=pre
# Source: model card (https://huggingface.co/nvidia/segformer-b1-finetuned-ade-512-512), "How to use", with the
# processor class of the transformers docs (https://huggingface.co/docs/transformers/model_doc/segformer; the card's
# SegformerFeatureExtractor is gone in transformers 5):
#   feature_extractor = SegformerFeatureExtractor.from_pretrained("nvidia/segformer-b1-finetuned-ade-512-512")
#   inputs = feature_extractor(images=image, return_tensors="pt")
# In transformers 5, SegformerImageProcessor is the torchvision backend: resize to 512x512 (bilinear, antialiased, on
# uint8), rescale 1/255 and normalize (ImageNet mean, std; fused). The size is fixed, as MODEL_INFERENCE needs it.
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is pixel_values [1, 3, 512, 512] as float32 bytes.
import base64

from PIL import Image
from transformers import SegformerImageProcessor

feature_extractor = SegformerImageProcessor.from_pretrained("nvidia/segformer-b1-finetuned-ade-512-512")


def pre(width, height, data):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    inputs = feature_extractor(images=image, return_tensors="pt")
    return inputs["pixel_values"].numpy().tobytes()  # Wrapper
