# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=papluca/xlm-roberta-base-language-detection level=port stage=pre
# The model card's tokenizer call without the transformers and tokenizers libraries: the steps of the model's
# tokenizer.json in plain Python (lib/sentencepiece_unigram.py): the Precompiled normalizer (SentencePiece's nmt_nfkc
# rules, generated/charsmap_xlm_roberta_langid.py), the WhitespaceSplit and Metaspace pre-tokenizers, the Unigram model
# (pieces and scores in generated/spm_xlm_roberta_langid.py, made by prepare.py), and <s> ... </s>, truncation and
# padding as the tokenizer call adds them. The ids are those of tokenizer.json, which already has fairseq's ids
# (<s> 0, <pad> 1, </s> 2, <unk> 3, SentencePiece piece i at i + 1).
import numpy as np

from charsmap_xlm_roberta_langid import CHARSMAP
from sentencepiece_unigram import PrecompiledNormalizer, UnigramModel, metaspace, parse_charsmap
from spm_xlm_roberta_langid import SCORES, VOCAB

MAX_LENGTH = 128
BOS, PAD, EOS, UNK = 0, 1, 2, 3
normalizer = PrecompiledNormalizer(parse_charsmap(CHARSMAP))
model = UnigramModel(VOCAB.split("\n"), [float(score) for score in SCORES.split("\n")], UNK)


def tokenize(text):
    ids = []
    for word in normalizer.normalize(text).split():
        for chunk in metaspace(word):
            ids += model.encode(chunk)
    return ids


def pre(text):
    ids = [BOS] + tokenize(text)[: MAX_LENGTH - 2] + [EOS]
    mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
    ids = ids + [PAD] * (MAX_LENGTH - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()
