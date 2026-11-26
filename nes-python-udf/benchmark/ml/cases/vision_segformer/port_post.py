# codon-fuzz: entry=post args=INT64,INT64,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=nvidia/segformer-b1-finetuned-ade-512-512 level=port stage=post
# SegformerImageProcessor.post_process_semantic_segmentation(outputs, target_sizes) and the pipeline's labels with numpy:
# the logits upsampled to the image size (lib/torch_interpolate.py: F.interpolate, bilinear, align_corners=False), the
# argmax over the classes, the pixel count per class. The labels are config.json's id2label as a module
# (generated/labels_segformer_ade20k.py, made by prepare.py).
import json

import numpy as np

from labels_segformer_ade20k import LABELS
from torch_interpolate import BILINEAR, interpolate

ID2LABEL = LABELS.split("\n")
LOGITS_SIZE = 128


def post(width, height, data):
    logits = np.frombuffer(data, dtype=np.float32).reshape(1, len(ID2LABEL), LOGITS_SIZE, LOGITS_SIZE)
    segmentation = interpolate(logits, height, width, BILINEAR)[0].argmax(axis=0)
    counts = np.bincount(segmentation.ravel(), minlength=len(ID2LABEL))
    result = []
    for label in range(len(ID2LABEL)):
        if counts[label] > 0:
            result.append({"label": ID2LABEL[label], "pixels": int(counts[label])})
    return json.dumps(result)
