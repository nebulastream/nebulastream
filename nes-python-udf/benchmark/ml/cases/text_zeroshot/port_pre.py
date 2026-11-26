# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=port stage=pre
# The zero-shot-classification pipeline's pairs (text, hypothesis_template.format(label)) and tokenizer call without the
# transformers and tokenizers libraries: the normalizer that transformers 5's DebertaV2Tokenizer sets (spaces, NFC,
# right strip), the Metaspace pre-tokenizer and the Unigram model in plain Python (lib/sentencepiece_unigram.py; pieces
# and scores in generated/spm_deberta_v3_zeroshot.py, made by prepare.py), and [CLS] text [SEP] hypothesis [SEP] with
# the truncation of the text only and padding to 128, one row per candidate label.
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
        ids = [CLS] + premise[: MAX_LENGTH - 3 - len(hypothesis)] + [SEP] + hypothesis + [SEP]
        mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
        rows.append(ids + [PAD] * (MAX_LENGTH - len(ids)) + mask)
    return np.array(rows, dtype=np.float32).tobytes()
