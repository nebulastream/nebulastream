# codon-fuzz: entry=post args=INT64,INT64,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-4
# ml-case: model=hustvl/yolos-tiny level=port stage=post
# YolosImageProcessor.post_process_object_detection(outputs, threshold=0.9, target_sizes) and the model card's id2label
# with numpy instead of torch: softmax over the classes, best class without "no object", boxes from (center x, center y,
# width, height) relative to the image to corners in pixels of the original image, threshold. id2label from config.json.
import json

import numpy as np

ID2LABEL = [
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
NUM_DETECTION_TOKENS = 100
NUM_LOGITS = len(ID2LABEL) + 1  # the classes and "no object"
THRESHOLD = 0.9


def post(width, height, logits, pred_boxes):
    logits = np.frombuffer(logits, dtype=np.float32).reshape(NUM_DETECTION_TOKENS, NUM_LOGITS)
    boxes = np.frombuffer(pred_boxes, dtype=np.float32).reshape(NUM_DETECTION_TOKENS, 4)
    # NES: Codon compiles np.exp(logits - logits.max(axis=1, keepdims=True)) to cnp_exp_float32, which NES does not
    # provide; np.exp(array - scalar) compiles, so the softmax is computed row by row.
    prob = np.zeros((NUM_DETECTION_TOKENS, NUM_LOGITS), dtype=np.float32)
    for i in range(NUM_DETECTION_TOKENS):
        exp = np.exp(logits[i] - logits[i].max())
        prob[i] = exp / exp.sum()
    scores = prob[:, :-1].max(axis=1)
    labels = prob[:, :-1].argmax(axis=1)
    center_x, center_y, box_width, box_height = boxes[:, 0], boxes[:, 1], boxes[:, 2], boxes[:, 3]
    boxes = np.stack([center_x - 0.5 * box_width, center_y - 0.5 * box_height,
                      center_x + 0.5 * box_width, center_y + 0.5 * box_height], axis=1)
    boxes = boxes * np.array([width, height, width, height], dtype=np.float32)
    detections = []
    for i in range(NUM_DETECTION_TOKENS):
        if float(scores[i]) > THRESHOLD:  # NES: Codon has no `float32 > float`
            detections.append({"label": ID2LABEL[int(labels[i])], "score": float(scores[i]),
                               "box": [float(v) for v in boxes[i]]})
    return json.dumps(detections)
