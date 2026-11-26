# codon-fuzz: entry=post args=INT64,INT64,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=hustvl/yolos-tiny+microsoft/resnet-50 level=verbatim stage=post
# Source: the two model cards, joined with the code a user writes between them.
#   https://huggingface.co/hustvl/yolos-tiny, "How to use":
#     results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
#     for score, label, box in zip(results["scores"], results["labels"], results["boxes"]):
#         print(f"Detected {model.config.id2label[label.item()]} with confidence {round(score.item(), 3)} at location {box}")
#   https://huggingface.co/microsoft/resnet-50, "How to use":
#     predicted_label = logits.argmax(-1).item()
#     print(model.config.id2label[predicted_label])
#   and the score of the label as transformers' image-classification pipeline gives it (softmax).
# Wrapper: the arguments are the original image size (width, height), the output of model A [1, 100, 96] (passed through
# the query) and the output of model B [1, K * 1000] (logits of the K crops of verbatim_glue.py). The post repeats the
# detection step of the glue to know which crop belongs to which box; the slots after the real crops (zeros) are dropped.
# The result is JSON: per box (best score first) the YOLOS label, score and box, and the ResNet label and score of its crop.
# ResNet's config.json id2label is the same list as google/vit-base-patch16-224's (generated/labels_vit_imagenet.py).
import json

import torch
from labels_vit_imagenet import LABELS  # Wrapper
from transformers import AutoConfig, YolosImageProcessor
from transformers.models.yolos.modeling_yolos import YolosObjectDetectionOutput

image_processor = YolosImageProcessor.from_pretrained("hustvl/yolos-tiny")
config = AutoConfig.from_pretrained("hustvl/yolos-tiny")  # Wrapper: model.config without the model
NUM_LOGITS = config.num_labels + 1  # Wrapper: the classes and "no object"
RESNET_ID2LABEL = dict(enumerate(LABELS.split("\n")))  # Wrapper: ResNet's model.config.id2label as a global
K = 4  # the number of crops per image: model B has a fixed batch


def post(width, height, detections, logits):
    output = torch.frombuffer(bytearray(detections), dtype=torch.float32).reshape(1, config.num_detection_tokens, -1)  # Wrapper
    outputs = YolosObjectDetectionOutput(logits=output[..., :NUM_LOGITS], pred_boxes=output[..., NUM_LOGITS:])  # Wrapper
    logits = torch.frombuffer(bytearray(logits), dtype=torch.float32).reshape(K, -1)  # Wrapper
    target_sizes = torch.tensor([(height, width)])  # Wrapper: image.size[::-1]
    results = image_processor.post_process_object_detection(outputs, threshold=0.9, target_sizes=target_sizes)[0]
    best = results["scores"].argsort(descending=True, stable=True)[:K]
    probabilities = logits.softmax(-1)
    objects = []
    for crop, i in enumerate(best.tolist()):
        predicted_label = logits[crop].argmax(-1).item()
        objects.append({"label": config.id2label[results["labels"][i].item()], "score": results["scores"][i].item(),
                        "box": results["boxes"][i].tolist(), "class": RESNET_ID2LABEL[predicted_label],
                        "class_score": probabilities[crop, predicted_label].item()})
    return json.dumps(objects)
