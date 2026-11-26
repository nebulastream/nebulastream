# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=port stage=pre
# The model card's pair encoding without the transformers library: transformers' slow BERT tokenizer (lib/bert_wordpiece.py,
# copied verbatim), the vocabulary of bert-base-uncased as a module (generated/vocab_bert_base_uncased.py, made by
# prepare.py), [CLS] query [SEP] passage [SEP] with token type 0 for the query part and 1 for the passage part, the
# tokenizers library's "longest_first" truncation to 512 tokens, and padding.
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
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    return tokens


def truncate_longest_first(first, second, max_length):
    """The lengths of the two sequences after "longest_first" truncation (tokenizers, utils/truncation.rs)."""
    n1, n2 = len(first), len(second)
    if n1 + n2 <= max_length:
        return n1, n2
    swap = n1 > n2
    if swap:
        n1, n2 = n2, n1
    if n1 > max_length:
        n2 = n1
    else:
        n2 = max(n1, max_length - n1)
    if n1 + n2 > max_length:
        n1 = max_length // 2
        n2 = n1 + max_length % 2
    if swap:
        n1, n2 = n2, n1
    return n1, n2


def pre(query, passage):
    query_tokens = tokenize(query)
    passage_tokens = tokenize(passage)
    n1, n2 = truncate_longest_first(query_tokens, passage_tokens, MAX_LENGTH - 3)
    first = ["[CLS]"] + query_tokens[:n1] + ["[SEP]"]
    second = passage_tokens[:n2] + ["[SEP]"]
    ids = [IDS[token] for token in first + second]
    padding = MAX_LENGTH - len(ids)
    mask = [1] * len(ids) + [0] * padding
    token_types = [0] * len(first) + [1] * len(second) + [0] * padding
    ids = ids + [IDS["[PAD]"]] * padding
    return np.array(ids + mask + token_types, dtype=np.float32).tobytes()
