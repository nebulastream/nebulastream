# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=verbatim stage=pre
# Source: model card (https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest), "Full classification
# example": preprocess() (copied unchanged below), tokenizer = AutoTokenizer.from_pretrained(MODEL),
# encoded_input = tokenizer(text, return_tensors='pt').
# Wrapper: the model is a stock export (input_ids and attention_mask, int64, dynamic sequence length), one VARSIZED field
# per tensor: pre gives the input_ids as int64 bytes without padding, truncated to the model's 512 positions (the model card
# does not truncate; the model has 514 positions, 2 of them are RoBERTa's offset), and mask() gives the attention_mask.
import numpy as np
from transformers import AutoTokenizer


# Preprocess text (username and link placeholders)
def preprocess(text):
    new_text = []
    for t in text.split(" "):
        t = '@user' if t.startswith('@') and len(t) > 1 else t
        t = 'http' if t.startswith('http') else t
        new_text.append(t)
    return " ".join(new_text)


MODEL = f"cardiffnlp/twitter-roberta-base-sentiment-latest"
tokenizer = AutoTokenizer.from_pretrained(MODEL)

MAX_LENGTH = 512  # Wrapper


def pre(text):
    text = preprocess(text)
    encoded_input = tokenizer(text, return_tensors='np', max_length=MAX_LENGTH, truncation=True)  # Wrapper: np, truncation
    return encoded_input['input_ids'][0].tobytes()  # Wrapper: the input_ids as int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of the tokenizer call; without padding, one 1 per id
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()
