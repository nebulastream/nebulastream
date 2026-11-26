# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=unitary/toxic-bert level=verbatim stage=pre
# Source: transformers text-classification pipeline (the model card shows only the detoxify library, whose `original`
# checkpoint is not this Hub model): classifier = pipeline("text-classification", model="unitary/toxic-bert", top_k=None)
# and the pipeline's preprocess() (transformers 5.24.1, pipelines/text_classification.py):
#   return self.tokenizer(inputs, return_tensors=return_tensors, **tokenizer_kwargs)
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 128 and truncated (the pipeline
# does neither by default) and input_ids and attention_mask are concatenated as float32 bytes (the exported model casts them
# back; token_type_ids are all 0 for one sequence, the model's default).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("unitary/toxic-bert")

MAX_LENGTH = 128  # Wrapper


def pre(text):
    inputs = tokenizer(text, return_tensors="np", padding="max_length", max_length=MAX_LENGTH, truncation=True)
    # Wrapper: one float32 tensor
    return np.concatenate([inputs["input_ids"][0], inputs["attention_mask"][0]]).astype(np.float32).tobytes()
