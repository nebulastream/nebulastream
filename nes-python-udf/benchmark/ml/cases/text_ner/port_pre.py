# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=dslim/bert-base-NER level=port stage=pre
# The pipeline's tokenizer call without the transformers library: transformers' slow BERT tokenizer (lib/bert_wordpiece.py,
# copied verbatim), cased (do_lower_case=False, as the model's tokenizer_config.json), the vocabulary as a module
# (generated/vocab_dslim_bert_base_ner.py, made by prepare.py), and the special tokens, truncation and padding.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_dslim_bert_base_ner import VOCAB

MAX_LENGTH = 128
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=False)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def pre(text):
    tokens = []
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    ids = [IDS["[CLS]"]] + [IDS[token] for token in tokens[: MAX_LENGTH - 2]] + [IDS["[SEP]"]]
    mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
    ids = ids + [IDS["[PAD]"]] * (MAX_LENGTH - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()
