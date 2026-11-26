# codon-fuzz: entry=post args=INT64,INT64,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/detr-resnet-50 level=port stage=post
# DetrImageProcessor.post_process_object_detection(outputs, threshold=0.9, target_sizes) and the model card's id2label
# with numpy instead of torch: softmax over the classes, best class without "no object", boxes from (center x, center y,
# width, height) relative to the image to corners in pixels of the original image, threshold. The labels (id2label of
# config.json) are in generated/labels_detr_coco.py (made by prepare.py).
import json

import numpy as np

from labels_detr_coco import LABELS

ID2LABEL = LABELS.split("\n")
NUM_QUERIES = 100
NUM_LOGITS = len(ID2LABEL) + 1  # the classes and "no object"
THRESHOLD = 0.9


def post(width, height, logits, pred_boxes):
    logits = np.frombuffer(logits, dtype=np.float32).reshape(NUM_QUERIES, NUM_LOGITS)
    boxes = np.frombuffer(pred_boxes, dtype=np.float32).reshape(NUM_QUERIES, 4)
    # NES: Codon compiles np.exp(logits - logits.max(axis=1, keepdims=True)) to cnp_exp_float32, which NES does not
    # provide; np.exp(array - scalar) compiles, so the softmax is computed row by row.
    prob = np.zeros((NUM_QUERIES, NUM_LOGITS), dtype=np.float32)
    for i in range(NUM_QUERIES):
        exp = np.exp(logits[i] - logits[i].max())
        prob[i] = exp / exp.sum()
    scores = prob[:, :-1].max(axis=1)
    labels = prob[:, :-1].argmax(axis=1)
    center_x, center_y, box_width, box_height = boxes[:, 0], boxes[:, 1], boxes[:, 2], boxes[:, 3]
    boxes = np.stack([center_x - 0.5 * box_width, center_y - 0.5 * box_height,
                      center_x + 0.5 * box_width, center_y + 0.5 * box_height], axis=1)
    boxes = boxes * np.array([width, height, width, height], dtype=np.float32)
    detections = []
    for i in range(NUM_QUERIES):
        if float(scores[i]) > THRESHOLD:  # NES: Codon has no `float32 > float`
            detections.append({"label": ID2LABEL[int(labels[i])], "score": float(scores[i]),
                               "box": [float(v) for v in boxes[i]]})
    return json.dumps(detections)
