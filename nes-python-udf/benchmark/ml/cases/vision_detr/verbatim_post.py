# codon-fuzz: entry=post args=INT64,INT64,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/detr-resnet-50 level=verbatim stage=post
# Source: model card (https://huggingface.co/facebook/detr-resnet-50), "How to use":
#   target_sizes = torch.tensor([image.size[::-1]])
#   results = processor.post_process_object_detection(outputs, target_sizes=target_sizes, threshold=0.9)[0]
#   for score, label, box in zip(results["scores"], results["labels"], results["boxes"]):
#       box = [round(i, 2) for i in box.tolist()]
#       print(f"Detected {model.config.id2label[label.item()]} with confidence {round(score.item(), 3)} at location {box}")
# Wrapper: the arguments are the original image size (width, height) and the model output [1, 100, 96] as float32 bytes:
# the exported model concatenates logits [1, 100, 92] and pred_boxes [1, 100, 4], as NES's MODEL_INFERENCE has one output.
# The result is the printed detections as JSON, without the rounding of the print.
import json

import torch
from transformers import AutoConfig, DetrImageProcessor
from transformers.models.detr.modeling_detr import DetrObjectDetectionOutput

processor = DetrImageProcessor.from_pretrained("facebook/detr-resnet-50", revision="no_timm")
config = AutoConfig.from_pretrained("facebook/detr-resnet-50", revision="no_timm")  # Wrapper: model.config without the model
NUM_LOGITS = config.num_labels + 1  # Wrapper: the classes and "no object"


def post(width, height, data):
    output = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, config.num_queries, -1)  # Wrapper
    outputs = DetrObjectDetectionOutput(logits=output[..., :NUM_LOGITS], pred_boxes=output[..., NUM_LOGITS:])  # Wrapper
    target_sizes = torch.tensor([(height, width)])  # Wrapper: image.size[::-1]
    results = processor.post_process_object_detection(outputs, target_sizes=target_sizes, threshold=0.9)[0]
    detections = []  # Wrapper
    for score, label, box in zip(results["scores"], results["labels"], results["boxes"]):
        box = box.tolist()
        detections.append({"label": config.id2label[label.item()], "score": score.item(), "box": box})  # Wrapper
    return json.dumps(detections)  # Wrapper
