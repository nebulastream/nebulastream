# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=unitary/toxic-bert level=verbatim stage=pre
# Source: transformers text-classification pipeline (the model card shows only the detoxify library, whose `original`
# checkpoint is not this Hub model): classifier = pipeline("text-classification", model="unitary/toxic-bert", top_k=None)
# and the pipeline's preprocess() (transformers 5.24.1, pipelines/text_classification.py):
#   return self.tokenizer(inputs, return_tensors=return_tensors, **tokenizer_kwargs)
# with the tokenizer_kwargs truncation=True (the pipeline does not truncate by default; the model has 512 positions).
# Wrapper: NES gives each model input tensor as one VARSIZED field of raw bytes. pre gives input_ids as int64 bytes (not
# padded: the exported model has a dynamic sequence length); mask and token_types give the tokenizer's attention_mask and
# token_type_ids for these ids.
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("unitary/toxic-bert")


def pre(text):
    inputs = tokenizer(text, return_tensors="np", truncation=True)
    return inputs["input_ids"][0].astype(np.int64).tobytes()  # Wrapper: int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of one sequence without padding is one 1 per token
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):  # Wrapper: the token_type_ids of one sequence are one 0 per token
    return np.zeros(len(input_ids) // 8, dtype=np.int64).tobytes()
