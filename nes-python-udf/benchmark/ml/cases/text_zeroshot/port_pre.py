# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=port stage=pre
# The zero-shot-classification pipeline's pairs (text, hypothesis_template.format(label)) and tokenizer call without the
# transformers and tokenizers libraries: the normalizer that transformers 5's DebertaV2Tokenizer sets (spaces, NFC,
# right strip), the Metaspace pre-tokenizer and the Unigram model in plain Python (lib/sentencepiece_unigram.py; pieces
# and scores in generated/spm_deberta_v3_zeroshot.py, made by prepare.py), and [CLS] text [SEP] hypothesis [SEP] with
# the truncation of the text only (pairs of at most 128 tokens), one row per candidate label, the rows padded to the
# longest. pre gives the input_ids [len(classes_verbalized), sequence] as int64 bytes, mask() the attention_mask.
import re
import unicodedata

import numpy as np

from sentencepiece_unigram import WHITE_SPACE, UnigramModel, metaspace
from spm_deberta_v3_zeroshot import SCORES, VOCAB

hypothesis_template = "This text is about {}"
classes_verbalized = ["politics", "economy", "entertainment", "environment", "sports"]

MAX_LENGTH = 128
PAD, CLS, SEP, UNK = 0, 1, 2, 3
model = UnigramModel(VOCAB.split("\n"), [float(score) for score in SCORES.split("\n")], UNK)
# The tokenizer's Replace(Regex("\s{2,}|[\n\r\t]"), " "), with the \s of Oniguruma (WHITE_SPACE).
SPACES = re.compile("[" + WHITE_SPACE + r"]{2,}|[\n\r\t]")


def normalize(text):
    text = SPACES.sub(" ", text)
    return unicodedata.normalize("NFC", text).rstrip(WHITE_SPACE)


def tokenize(text):
    ids = []
    for chunk in metaspace(normalize(text)):
        ids += model.encode(chunk)
    return ids


def pre(text):
    premise = tokenize(text)
    rows = []
    for label in classes_verbalized:
        hypothesis = tokenize(hypothesis_template.format(label))
        rows.append([CLS] + premise[: MAX_LENGTH - 3 - len(hypothesis)] + [SEP] + hypothesis + [SEP])
    longest = max(len(ids) for ids in rows)
    return np.array([ids + [PAD] * (longest - len(ids)) for ids in rows], dtype=np.int64).tobytes()


def mask(input_ids):
    """The attention mask: 1 for each id that is not padding."""
    return (np.frombuffer(input_ids, dtype=np.int64) != PAD).astype(np.int64).tobytes()
