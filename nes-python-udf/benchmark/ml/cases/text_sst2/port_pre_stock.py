# codon-fuzz: entry=ids args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-uncased-finetuned-sst-2-english level=port stage=pre
# The pre of port_pre.py for the stock export (stock_export.py, query_stock.test): the token ids as int64 without padding
# (the model's sequence length is dynamic), and the attention mask for them in a second function. The tokenizer as in
# port_pre.py; truncation to the model's 512 positions.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

MAX_LENGTH = 512
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=True)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def ids(text):
    tokens = []
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    token_ids = [IDS["[CLS]"]] + [IDS[token] for token in tokens[: MAX_LENGTH - 2]] + [IDS["[SEP]"]]
    return np.array(token_ids, dtype=np.int64).tobytes()


def mask(token_ids):
    """The attention mask of unpadded ids: one 1 per id."""
    return np.ones(len(token_ids) // 8, dtype=np.int64).tobytes()
