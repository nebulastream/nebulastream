# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-cased-distilled-squad level=port stage=pre
# The question-answering pipeline's tokenizer call without the transformers library: transformers' slow BERT tokenizer
# (lib/bert_wordpiece.py, copied verbatim), cased (do_lower_case=False, as the model's tokenizer_config.json), the
# vocabulary as a module (generated/vocab_distilbert_base_cased_squad.py, made by prepare.py), and the pair encoding
# [CLS] question [SEP] context [SEP], with the context truncated to the first window of 384 tokens, and padding.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_distilbert_base_cased_squad import VOCAB

MAX_SEQ_LEN = 384
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=False)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def tokenize(text):
    tokens = []
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    return tokens


def pre(question, context):
    question_tokens = tokenize(question)
    context_tokens = tokenize(context)[: MAX_SEQ_LEN - 3 - len(question_tokens)]
    tokens = ["[CLS]"] + question_tokens + ["[SEP]"] + context_tokens + ["[SEP]"]
    ids = [IDS[token] for token in tokens]
    mask = [1] * len(ids) + [0] * (MAX_SEQ_LEN - len(ids))
    ids = ids + [IDS["[PAD]"]] * (MAX_SEQ_LEN - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()
