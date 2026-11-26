# codon-fuzz: entry=post args=INT64,INT64,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=hustvl/yolos-tiny+microsoft/resnet-50 level=port stage=post
# The steps of verbatim_post.py with numpy: the detection step of port_glue.py again (post_process_object_detection with
# threshold 0.9, best K = 4 boxes), so that crop k of model B belongs to detection k; then per real crop the argmax of the
# ResNet logits, its label (config.json's id2label, generated/labels_vit_imagenet.py) and its softmax score. The slots
# after the real crops are zeros in the glue and are dropped here. YOLOS id2label from config.json, as in
# cases/vision_yolos/port_post.py.
import json

import numpy as np

from labels_vit_imagenet import LABELS

YOLOS_ID2LABEL = [
    "N/A", "person", "bicycle", "car", "motorcycle", "airplane", "bus", "train", "truck", "boat", "traffic light",
    "fire hydrant", "N/A", "stop sign", "parking meter", "bench", "bird", "cat", "dog", "horse", "sheep", "cow",
    "elephant", "bear", "zebra", "giraffe", "N/A", "backpack", "umbrella", "N/A", "N/A", "handbag", "tie", "suitcase",
    "frisbee", "skis", "snowboard", "sports ball", "kite", "baseball bat", "baseball glove", "skateboard", "surfboard",
    "tennis racket", "bottle", "N/A", "wine glass", "cup", "fork", "knife", "spoon", "bowl", "banana", "apple",
    "sandwich", "orange", "broccoli", "carrot", "hot dog", "pizza", "donut", "cake", "chair", "couch", "potted plant",
    "bed", "N/A", "dining table", "N/A", "N/A", "toilet", "N/A", "tv", "laptop", "mouse", "remote", "keyboard",
    "cell phone", "microwave", "oven", "toaster", "sink", "refrigerator", "N/A", "book", "clock", "vase", "scissors",
    "teddy bear", "hair drier", "toothbrush",
]
RESNET_ID2LABEL = LABELS.split("\n")
NUM_DETECTION_TOKENS = 100
NUM_LOGITS = len(YOLOS_ID2LABEL) + 1  # the classes and "no object"
THRESHOLD = 0.9
K = 4


def detect(width, height, data):
    """The detections of post_process_object_detection as (score, label, box), best score first."""
    output = np.frombuffer(data, dtype=np.float32).reshape(NUM_DETECTION_TOKENS, NUM_LOGITS + 4)
    center_x, center_y, box_width, box_height = output[:, -4], output[:, -3], output[:, -2], output[:, -1]
    boxes = np.stack([center_x - 0.5 * box_width, center_y - 0.5 * box_height,
                      center_x + 0.5 * box_width, center_y + 0.5 * box_height], axis=1)
    boxes = boxes * np.array([width, height, width, height], dtype=np.float32)
    detections = []
    for i in range(NUM_DETECTION_TOKENS):
        logits = output[i, :NUM_LOGITS]
        exp = np.exp(logits - logits.max())
        prob = exp / exp.sum()
        score = float(prob[:-1].max())
        if score > THRESHOLD:
            detections.append((score, YOLOS_ID2LABEL[int(prob[:-1].argmax())], [float(v) for v in boxes[i]]))
    detections.sort(key=lambda detection: -detection[0])
    return detections


def post(width, height, detections, logits):
    logits = np.frombuffer(logits, dtype=np.float32).reshape(K, len(RESNET_ID2LABEL))
    objects = []
    for k, (score, label, box) in enumerate(detect(width, height, detections)[:K]):
        exp = np.exp(logits[k] - logits[k].max())
        predicted_label = int(logits[k].argmax())
        objects.append({"label": label, "score": score, "box": box, "class": RESNET_ID2LABEL[predicted_label],
                        "class_score": float(exp[predicted_label] / exp.sum())})
    return json.dumps(objects)
