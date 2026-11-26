# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=port stage=pre
# The fill-mask pipeline's tokenizer call without the transformers library: transformers' slow BERT tokenizer
# (lib/bert_wordpiece.py, copied verbatim), the vocabulary as a module (generated/vocab_bert_base_uncased.py, made by
# prepare.py), and the special tokens, truncation and padding that the tokenizer call adds. [MASK] is a special token: the
# tokenizer splits the text at it before the basic tokenizer runs (the basic tokenizer would lowercase it and split off
# the brackets), so it stays one token.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

MAX_LENGTH = 64
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=True)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def tokenize(text):
    tokens = []
    for i, part in enumerate(text.split("[MASK]")):
        if i > 0:
            tokens.append("[MASK]")
        for word in basic.tokenize(part):
            tokens.extend(wordpiece.tokenize(word))
    return tokens


def pre(text):
    ids = [IDS["[CLS]"]] + [IDS[token] for token in tokenize(text)[: MAX_LENGTH - 2]] + [IDS["[SEP]"]]
    if IDS["[MASK]"] not in ids:
        raise ValueError("No mask_token ([MASK]) found on the input")
    mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
    ids = ids + [IDS["[PAD]"]] * (MAX_LENGTH - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()
