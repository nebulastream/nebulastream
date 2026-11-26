# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=verbatim stage=pre
# Source: model card (https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2), "Usage with Transformers":
#   tokenizer = AutoTokenizer.from_pretrained('cross-encoder/ms-marco-MiniLM-L6-v2')
#   features = tokenizer([query, ...], [passage, ...], padding=True, truncation=True, return_tensors="pt")
# CrossEncoder.predict ("Usage with SentenceTransformers") makes the same call: padding, truncation="longest_first",
# max_length = model_max_length = 512.
# Wrapper: the model is a stock export (input_ids, attention_mask and token_type_ids, int64, dynamic sequence length), one
# VARSIZED field per tensor and one pair per call: pre gives the input_ids as int64 bytes (padding=True pads nothing for one
# pair), mask() the attention_mask and token_types() the token_type_ids of the tokenizer call, both from the input_ids.
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained('cross-encoder/ms-marco-MiniLM-L6-v2')


def pre(query, passage):
    features = tokenizer([query], [passage], padding=True, truncation=True, return_tensors="np")  # Wrapper: was "pt"
    return features['input_ids'][0].tobytes()  # Wrapper: the input_ids as int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of the tokenizer call; without padding, one 1 per id
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):  # Wrapper: the token_type_ids of the tokenizer call: 0 up to the first [SEP], 1 after it
    ids = np.frombuffer(input_ids, dtype=np.int64)
    first_sep = int(np.argmax(ids == tokenizer.sep_token_id))
    return (np.arange(len(ids)) > first_sep).astype(np.int64).tobytes()
