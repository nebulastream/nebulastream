# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=port stage=pre
# The fill-mask pipeline's tokenizer call without the transformers library: transformers' slow BERT tokenizer
# (lib/bert_wordpiece.py, copied verbatim), the vocabulary as a module (generated/vocab_bert_base_uncased.py, made by
# prepare.py), and the special tokens and truncation (to the model's 512 positions) that the tokenizer call adds. [MASK]
# is a special token: the tokenizer splits the text at it before the basic tokenizer runs (the basic tokenizer would
# lowercase it and split off the brackets), so it stays one token. pre gives input_ids as int64 bytes without padding (the
# sequence length of the model is dynamic); mask and token_types give the attention_mask and token_type_ids of these ids.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

MAX_LENGTH = 512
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
    return np.array(ids, dtype=np.int64).tobytes()


def mask(input_ids):
    """The attention mask of unpadded token ids (int64 bytes): one 1 per id."""
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):
    """The token type ids of one sequence (int64 bytes): one 0 per id."""
    return np.zeros(len(input_ids) // 8, dtype=np.int64).tobytes()
