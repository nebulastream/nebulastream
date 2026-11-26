# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=verbatim stage=pre
# Source: model card (https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2), "Usage with Transformers":
#   tokenizer = AutoTokenizer.from_pretrained('cross-encoder/ms-marco-MiniLM-L6-v2')
#   features = tokenizer([query, ...], [passage, ...], padding=True, truncation=True, return_tensors="pt")
# CrossEncoder.predict ("Usage with SentenceTransformers") makes the same call: padding, truncation="longest_first",
# max_length = model_max_length = 512.
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 512 (not to the longest pair)
# and input_ids, attention_mask and token_type_ids are concatenated as float32 bytes (the exported model casts them back).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained('cross-encoder/ms-marco-MiniLM-L6-v2')

MAX_LENGTH = 512  # Wrapper


def pre(query, passage):
    features = tokenizer([query], [passage], padding='max_length', max_length=MAX_LENGTH, truncation=True, return_tensors="np")
    # Wrapper: one float32 tensor
    return np.concatenate([features['input_ids'][0], features['attention_mask'][0],
                           features['token_type_ids'][0]]).astype(np.float32).tobytes()
