# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=verbatim stage=pre
# Source: model card (https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2), "Usage (HuggingFace Transformers)":
#   tokenizer = AutoTokenizer.from_pretrained('sentence-transformers/all-MiniLM-L6-v2')
#   encoded_input = tokenizer(sentences, padding=True, truncation=True, return_tensors='pt')
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 128 (not to the longest
# sentence) and input_ids and attention_mask are concatenated as float32 bytes (the exported model casts them back).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained('sentence-transformers/all-MiniLM-L6-v2')

MAX_LENGTH = 128  # Wrapper


def pre(text):
    sentences = [text]  # Wrapper
    encoded_input = tokenizer(sentences, padding='max_length', max_length=MAX_LENGTH, truncation=True, return_tensors='np')
    # Wrapper: one float32 tensor
    return np.concatenate([encoded_input['input_ids'][0], encoded_input['attention_mask'][0]]).astype(np.float32).tobytes()
