# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=unitary/toxic-bert level=port stage=pre
# The text-classification pipeline's tokenizer call without the transformers library: transformers' slow BERT tokenizer
# (lib/bert_wordpiece.py, copied verbatim; lower case, the BertTokenizer default, as tokenizer_config.json sets nothing),
# the vocabulary of bert-base-uncased as a module (generated/vocab_bert_base_uncased.py, made by prepare.py), and the
# special tokens and truncation (to the model's 512 positions) that the tokenizer call adds. pre gives input_ids as int64
# bytes without padding (the sequence length of the model is dynamic); mask and token_types give the attention_mask and
# token_type_ids of these ids.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

MAX_LENGTH = 512
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=True)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def pre(text):
    tokens = []
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    ids = [IDS["[CLS]"]] + [IDS[token] for token in tokens[: MAX_LENGTH - 2]] + [IDS["[SEP]"]]
    return np.array(ids, dtype=np.int64).tobytes()


def mask(input_ids):
    """The attention mask of unpadded token ids (int64 bytes): one 1 per id."""
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def token_types(input_ids):
    """The token type ids of one sequence (int64 bytes): one 0 per id."""
    return np.zeros(len(input_ids) // 8, dtype=np.int64).tobytes()
