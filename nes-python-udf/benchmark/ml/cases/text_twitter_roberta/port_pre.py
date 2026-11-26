# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cardiffnlp/twitter-roberta-base-sentiment-latest level=port stage=pre
# The model card's preprocess() (unchanged) and tokenizer call without the transformers library: the byte-level BPE of
# GPT-2's encoder.py (lib/gpt2_bpe.py, copied verbatim; RoBERTa uses it unchanged, with the regex package for \p{L} and
# \p{N}), the vocabulary (vocab.json) and the merges (merges.txt) as modules (generated/vocab_twitter_roberta.py and
# generated/merges_twitter_roberta.py, made by prepare.py; merge i is line i), and the special tokens <s> and </s> and
# truncation that the tokenizer call adds. The Encoder is built as get_encoder() of encoder.py builds it. The model is a
# stock export with a dynamic sequence length: pre gives the input_ids as int64 bytes without padding (truncated to the
# model's 512 positions), mask() the attention_mask for them.
import numpy as np

from gpt2_bpe import Encoder
from merges_twitter_roberta import VOCAB as MERGES
from vocab_twitter_roberta import VOCAB

MAX_LENGTH = 512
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
    return np.array(ids, dtype=np.int64).tobytes()


def mask(input_ids):
    """The attention mask of unpadded ids: one 1 per id."""
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()
