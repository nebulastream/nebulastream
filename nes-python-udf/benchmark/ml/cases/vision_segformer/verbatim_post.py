# codon-fuzz: entry=post args=INT64,INT64,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=nvidia/segformer-b1-finetuned-ade-512-512 level=verbatim stage=post
# Source: transformers docs (https://huggingface.co/docs/transformers/model_doc/segformer) and the image-segmentation
# pipeline (transformers/pipelines/image_segmentation.py, subtask "semantic"):
#   segmentation = processor.post_process_semantic_segmentation(outputs, target_sizes=[image.size[::-1]])[0]
#   labels = np.unique(segmentation)
#   for label in labels:
#       mask = (segmentation == label) * 255
#       label = self.model.config.id2label[label]
# post_process_semantic_segmentation upsamples the logits [1, 150, 128, 128] to the image size (F.interpolate, bilinear,
# align_corners=False) and takes the argmax over the classes.
# Wrapper: the arguments are the original image size (width, height) and the logits as float32 bytes. The result is, per
# label of the pipeline, the pixel count of its mask (JSON, in the order of the class ids).
import json

import numpy as np
import torch
from transformers import SegformerImageProcessor
from transformers.modeling_outputs import SemanticSegmenterOutput

from labels_segformer_ade20k import LABELS  # Wrapper

processor = SegformerImageProcessor.from_pretrained("nvidia/segformer-b1-finetuned-ade-512-512")
ID2LABEL = dict(enumerate(LABELS.split("\n")))  # Wrapper: config.json's id2label as a global (generated module)


def post(width, height, data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, len(ID2LABEL), 128, 128)  # Wrapper
    outputs = SemanticSegmenterOutput(logits=logits)  # Wrapper
    segmentation = processor.post_process_semantic_segmentation(outputs, target_sizes=[(height, width)])[0]
    segmentation = segmentation.numpy()
    labels = np.unique(segmentation)
    result = []  # Wrapper
    for label in labels:
        mask = (segmentation == label) * 255
        result.append({"label": ID2LABEL[int(label)], "pixels": int((mask == 255).sum())})  # Wrapper
    return json.dumps(result)  # Wrapper
