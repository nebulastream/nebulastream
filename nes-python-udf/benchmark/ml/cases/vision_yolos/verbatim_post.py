# codon-fuzz: entry=post args=INT64,INT64,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=hustvl/yolos-tiny level=verbatim stage=post
# Source: model card (https://huggingface.co/hustvl/yolos-tiny), "How to use":
#   target_sizes = torch.tensor([image.size[::-1]])
#   results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
#   for score, label, box in zip(results["scores"], results["labels"], results["boxes"]):
#       box = [round(i, 2) for i in box.tolist()]
#       print(f"Detected {model.config.id2label[label.item()]} with confidence {round(score.item(), 3)} at location {box}")
# Wrapper: the arguments are the original image size (width, height) and the model outputs logits [1, 100, 92] and
# pred_boxes [1, 100, 4] as float32 bytes. The result is the printed detections as JSON, without the rounding of the
# print.
import json

import torch
from transformers import AutoConfig, YolosImageProcessor
from transformers.models.yolos.modeling_yolos import YolosObjectDetectionOutput

image_processor = YolosImageProcessor.from_pretrained("hustvl/yolos-tiny")
config = AutoConfig.from_pretrained("hustvl/yolos-tiny")  # Wrapper: model.config without the model


def post(width, height, logits, pred_boxes):
    logits = torch.frombuffer(bytearray(logits), dtype=torch.float32).reshape(1, config.num_detection_tokens, -1)  # Wrapper
    pred_boxes = torch.frombuffer(bytearray(pred_boxes), dtype=torch.float32).reshape(1, config.num_detection_tokens, 4)  # Wrapper
    outputs = YolosObjectDetectionOutput(logits=logits, pred_boxes=pred_boxes)  # Wrapper
    target_sizes = torch.tensor([(height, width)])  # Wrapper: image.size[::-1]
    results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
    detections = []  # Wrapper
    for score, label, box in zip(results["scores"], results["labels"], results["boxes"]):
        box = box.tolist()
        detections.append({"label": config.id2label[label.item()], "score": score.item(), "box": box})  # Wrapper
    return json.dumps(detections)  # Wrapper
