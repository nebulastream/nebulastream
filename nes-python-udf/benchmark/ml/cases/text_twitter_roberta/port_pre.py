# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=port stage=pre
# The model card's preprocess() (unchanged) and tokenizer call without the transformers library: the byte-level BPE of
# GPT-2's encoder.py (lib/gpt2_bpe.py, copied verbatim; RoBERTa uses it unchanged, with the regex package for \p{L} and
# \p{N}), the vocabulary (vocab.json) and the merges (merges.txt) as modules (generated/vocab_twitter_roberta.py and
# generated/merges_twitter_roberta.py, made by prepare.py; merge i is line i), and the special tokens <s> and </s>,
# truncation and padding that the tokenizer call adds. The Encoder is built as get_encoder() of encoder.py builds it.
import numpy as np

from gpt2_bpe import Encoder
from merges_twitter_roberta import VOCAB as MERGES
from vocab_twitter_roberta import VOCAB

MAX_LENGTH = 128
encoder = Encoder(
    encoder={token: index for index, token in enumerate(VOCAB.split("\n"))},
    bpe_merges=[tuple(merge_str.split()) for merge_str in MERGES.split("\n")],
)


# Preprocess text (username and link placeholders)
def preprocess(text):
    new_text = []
    for t in text.split(" "):
        t = '@user' if t.startswith('@') and len(t) > 1 else t
        t = 'http' if t.startswith('http') else t
        new_text.append(t)
    return " ".join(new_text)


def pre(text):
    text = preprocess(text)
    ids = [encoder.encoder["<s>"]] + encoder.encode(text)[: MAX_LENGTH - 2] + [encoder.encoder["</s>"]]
    mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
    ids = ids + [encoder.encoder["<pad>"]] * (MAX_LENGTH - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()
