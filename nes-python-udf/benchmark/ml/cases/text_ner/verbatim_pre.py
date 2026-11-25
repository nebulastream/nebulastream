# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=dslim/bert-base-NER level=verbatim stage=pre
# Source: model card (https://huggingface.co/dslim/bert-base-NER), "How to use":
#   tokenizer = AutoTokenizer.from_pretrained("dslim/bert-base-NER"); nlp = pipeline("ner", model=model, tokenizer=tokenizer)
# and the tokenizer call of the token-classification pipeline (transformers/pipelines/token_classification.py, preprocess).
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 128 and input_ids and
# attention_mask are concatenated as float32 bytes (the exported model casts them back).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("dslim/bert-base-NER")

MAX_LENGTH = 128  # Wrapper


def pre(text):
    inputs = tokenizer(text, return_tensors="np", padding="max_length", max_length=MAX_LENGTH, truncation=True)
    # Wrapper: one float32 tensor
    return np.concatenate([inputs["input_ids"][0], inputs["attention_mask"][0]]).astype(np.float32).tobytes()
