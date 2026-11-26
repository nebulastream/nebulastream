# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=cross-encoder/ms-marco-MiniLM-L6-v2 level=port stage=pre
# The model card's pair encoding without the transformers library: transformers' slow BERT tokenizer (lib/bert_wordpiece.py,
# copied verbatim), the vocabulary of bert-base-uncased as a module (generated/vocab_bert_base_uncased.py, made by
# prepare.py), [CLS] query [SEP] passage [SEP] with token type 0 for the query part and 1 for the passage part, the
# tokenizers library's "longest_first" truncation to 512 tokens. The model is a stock export with a dynamic sequence
# length: pre gives the input_ids as int64 bytes without padding, mask() the attention_mask and token_types() the
# token_type_ids (0 up to the first [SEP], 1 after it) for them.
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
    return np.array([IDS[token] for token in first + second], dtype=np.int64).tobytes()


def mask(input_ids):
    """The attention mask of unpadded ids: one 1 per id."""
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):
    """Token type 0 for [CLS] query [SEP], 1 for passage [SEP]."""
    ids = np.frombuffer(input_ids, dtype=np.int64)
    first_sep = int(np.argmax(ids == IDS["[SEP]"]))
    return (np.arange(len(ids)) > first_sep).astype(np.int64).tobytes()
