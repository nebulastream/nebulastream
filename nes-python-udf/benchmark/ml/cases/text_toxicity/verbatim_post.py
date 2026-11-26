# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=unitary/toxic-bert level=verbatim stage=post
# Source: transformers text-classification pipeline: classifier = pipeline("text-classification",
# model="unitary/toxic-bert", top_k=None); classifier(text, function_to_apply="sigmoid"). The pipeline's own postprocess()
# (transformers/pipelines/text_classification.py): a sigmoid per label (config.json: problem_type
# "multi_label_classification", which also is the default for this model), all 6 labels sorted by score.
# Wrapper: the post UDF takes the logits ([1, 6] float32 bytes) and puts them in place of the model call. The result is
# the list of {"label", "score"} as JSON.
import json

import torch
from transformers import pipeline

classifier = pipeline("text-classification", model="unitary/toxic-bert", top_k=None)
# Wrapper: the postprocess parameters that classifier(text, top_k=None, function_to_apply="sigmoid") sets
_, _, postprocess_params = classifier._sanitize_parameters(top_k=None, function_to_apply="sigmoid")


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    return json.dumps(classifier.postprocess({"logits": logits}, **postprocess_params))  # Wrapper
