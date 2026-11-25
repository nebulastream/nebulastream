# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=verbatim stage=pre
# Source: model card (https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest), "Full classification
# example": preprocess() (copied unchanged below), tokenizer = AutoTokenizer.from_pretrained(MODEL),
# encoded_input = tokenizer(text, return_tensors='pt').
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded (and truncated: the model card
# does not truncate) to 128, and input_ids and attention_mask are concatenated as float32 bytes (the exported model casts
# them back).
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

MAX_LENGTH = 128  # Wrapper


def pre(text):
    text = preprocess(text)
    encoded_input = tokenizer(text, return_tensors='np', padding='max_length', max_length=MAX_LENGTH, truncation=True)
    # Wrapper: one float32 tensor
    return np.concatenate([encoded_input['input_ids'][0], encoded_input['attention_mask'][0]]).astype(np.float32).tobytes()
