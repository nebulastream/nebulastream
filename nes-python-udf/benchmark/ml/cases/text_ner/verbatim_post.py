# codon-fuzz: entry=post args=VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=dslim/bert-base-NER level=verbatim stage=post
# Source: model card (https://huggingface.co/dslim/bert-base-NER), "How to use": nlp = pipeline("ner", model=model,
# tokenizer=tokenizer), here with aggregation_strategy="simple" (B-/I- tags grouped into entities). The grouping is the
# pipeline's own postprocess() (transformers/pipelines/token_classification.py).
# Wrapper: the post UDF takes the original text and the logits ([1, 128, 9] float32 bytes), as a query does with
# post(text, MODEL_INFERENCE(model, pre(text))). The pipeline's postprocess needs what its preprocess and _forward return
# (input ids, special-token mask, offsets): the wrapper tokenizes the text again as the pipeline does and puts the
# logits of MODEL_INFERENCE in place of the model call. The result is the entity list as JSON (score as a float).
import json

import torch
from transformers import AutoModelForTokenClassification, AutoTokenizer, pipeline
from transformers.pipelines import AggregationStrategy

tokenizer = AutoTokenizer.from_pretrained("dslim/bert-base-NER")
model = AutoModelForTokenClassification.from_pretrained("dslim/bert-base-NER")

nlp = pipeline("ner", model=model, tokenizer=tokenizer, aggregation_strategy="simple")

MAX_LENGTH = 128  # Wrapper


def post(text, data):
    # Wrapper: the outputs of the pipeline's preprocess and _forward, with the logits of MODEL_INFERENCE
    inputs = tokenizer(text, return_tensors="pt", padding="max_length", max_length=MAX_LENGTH, truncation=True,
                       return_special_tokens_mask=True, return_offsets_mapping=True)
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, MAX_LENGTH, -1)
    model_outputs = {"logits": logits, "special_tokens_mask": inputs["special_tokens_mask"],
                     "offset_mapping": inputs["offset_mapping"], "sentence": text, "is_last": True,
                     "input_ids": inputs["input_ids"]}
    ner_results = nlp.postprocess([model_outputs], aggregation_strategy=AggregationStrategy.SIMPLE)
    return json.dumps([dict(entity, score=float(entity["score"])) for entity in ner_results])  # Wrapper
