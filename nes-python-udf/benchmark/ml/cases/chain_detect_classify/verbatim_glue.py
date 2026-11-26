# codon-fuzz: entry=glue args=INT64,INT64,VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/glue.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=hustvl/yolos-tiny+microsoft/resnet-50 level=verbatim stage=glue
# Source: the two model cards, joined with the code a user writes between them.
#   https://huggingface.co/hustvl/yolos-tiny, "How to use":
#     results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
#   https://huggingface.co/microsoft/resnet-50, "How to use":
#     inputs = processor(image, return_tensors="pt")
#   Between them: the K = 4 boxes with the best scores, PIL's Image.crop of each box from the original image, the ResNet
#   processor on the list of crops (one batch), zeros for the missing crops.
# Wrapper: the arguments are the original image (width, height, base64 of the raw RGB pixels, passed through from the
# source) and the output of model A [1, 100, 96] (logits and pred_boxes concatenated, see vision_yolos). The result is the
# input of model B: pixel_values [K, 3, 224, 224] as float32 bytes; model B takes it as [1, K * 3 * 224 * 224] (NES needs
# a leading dimension of 1) and reshapes it inside. The post UDF finds the number of real crops again from the output of
# model A.
import base64

import torch
from PIL import Image
from transformers import AutoConfig, AutoImageProcessor, YolosImageProcessor
from transformers.models.yolos.modeling_yolos import YolosObjectDetectionOutput

image_processor = YolosImageProcessor.from_pretrained("hustvl/yolos-tiny")
processor = AutoImageProcessor.from_pretrained("microsoft/resnet-50")
config = AutoConfig.from_pretrained("hustvl/yolos-tiny")  # Wrapper: model.config without the model
NUM_LOGITS = config.num_labels + 1  # Wrapper: the classes and "no object"
K = 4  # the number of crops per image: model B has a fixed batch


def glue(width, height, data, output):
    image = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    output = torch.frombuffer(bytearray(output), dtype=torch.float32).reshape(1, config.num_detection_tokens, -1)  # Wrapper
    outputs = YolosObjectDetectionOutput(logits=output[..., :NUM_LOGITS], pred_boxes=output[..., NUM_LOGITS:])  # Wrapper
    target_sizes = torch.tensor([image.size[::-1]])
    results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
    best = results["scores"].argsort(descending=True, stable=True)[:K]
    crops = [image.crop(results["boxes"][i].tolist()) for i in best]
    pixel_values = torch.zeros(K, 3, 224, 224)
    if crops:
        pixel_values[:len(crops)] = processor(crops, return_tensors="pt")["pixel_values"]
    return pixel_values.numpy().tobytes()  # Wrapper
