# codon-fuzz: entry=post args=VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-4 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=port stage=post
# The fill-mask pipeline's postprocess (top_k=5) without transformers and torch: the text is tokenized again (as port_pre)
# to find the mask position and the input ids; softmax of the logits at the mask position, the 5 best tokens, and for
# each the pipeline's dict: score, token, token_str (the token decoded alone) and sequence (the input with the token at the
# mask, decoded without special tokens). The decoding is the tokenizers library's WordPiece decoder (cleanup=True, as
# tokenizer.json of the model): "##" pieces join the previous token, other tokens get a space, and the cleanup
# (" ." -> ".", ...) runs on each token. [UNK] is a special token, so the sequence drops it.
import json

import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

MAX_LENGTH = 64
TOP_K = 5
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
SPECIAL_TOKENS = {"[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]"}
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


def clean_up_tokenization(text):
    text = (
        text.replace(" .", ".")
        .replace(" ?", "?")
        .replace(" !", "!")
        .replace(" ,", ",")
        .replace(" ' ", "'")
        .replace(" n't", "n't")
        .replace(" 'm", "'m")
        .replace(" do not", " don't")
        .replace(" 's", "'s")
        .replace(" 've", "'ve")
        .replace(" 're", "'re")
    )
    return text


def decode(tokens, skip_special_tokens=False):
    if skip_special_tokens:
        tokens = [token for token in tokens if token not in SPECIAL_TOKENS]
    parts = []
    for i, token in enumerate(tokens):
        if i != 0:
            token = token[2:] if token.startswith("##") else " " + token
        parts.append(clean_up_tokenization(token))
    return "".join(parts)


def post(text, data):
    tokens = ["[CLS]"] + tokenize(text)[: MAX_LENGTH - 2] + ["[SEP]"]
    masked_index = tokens.index("[MASK]")
    logits = np.frombuffer(data, dtype=np.float32).reshape(MAX_LENGTH, -1)[masked_index]
    exp = np.exp(logits - logits.max())
    probs = exp / exp.sum()
    predictions = np.argsort(-probs)[:TOP_K]
    result = []
    for p in predictions:
        token = TOKENS[p]
        filled = tokens.copy()
        filled[masked_index] = token
        result.append({"score": float(probs[p]), "token": int(p), "token_str": decode([token]),
                       "sequence": decode(filled, skip_special_tokens=True)})
    return json.dumps(result)
