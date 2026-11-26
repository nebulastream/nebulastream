# codon-fuzz: entry=post args=BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-4 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=port stage=post
# The fill-mask pipeline's postprocess (top_k=5) without transformers and torch. The post takes the input_ids (the model
# input field, int64 bytes, passed through MODEL_INFERENCE) and the logits ([1, L, 30522] float32 for the L unpadded
# tokens). Softmax of the logits at the mask position, the 5 best tokens, and for each the pipeline's dict: score, token,
# token_str (the token decoded alone) and sequence (the input with the token at the mask, decoded without special tokens). The decoding is the tokenizers library's WordPiece decoder (cleanup=True, as
# tokenizer.json of the model): "##" pieces join the previous token, other tokens get a space, and the cleanup
# (" ." -> ".", ...) runs on each token. [UNK] is a special token, so the sequence drops it.
import json

import numpy as np

from vocab_bert_base_uncased import VOCAB

TOP_K = 5
TOKENS = VOCAB.split("\n")
SPECIAL_TOKENS = {"[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]"}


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


def post(input_ids, data):
    tokens = [TOKENS[int(i)] for i in np.frombuffer(input_ids, dtype=np.int64)]
    masked_index = tokens.index("[MASK]")
    logits = np.frombuffer(data, dtype=np.float32).reshape(len(tokens), -1)[masked_index]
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
