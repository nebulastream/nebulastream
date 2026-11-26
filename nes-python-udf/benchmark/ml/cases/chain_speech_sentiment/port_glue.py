# codon-fuzz: entry=glue args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/glue.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/wav2vec2-base-960h+distilbert/distilbert-base-uncased-finetuned-sst-2-english level=port stage=glue
# Chain stage 2 of 3 (between model A and model B), without torch and transformers:
# - transcribe(): the CTC greedy decoding of cases/audio_wav2vec2/port_post.py (argmax, group repeated tokens, drop the
#   pad token, which is the CTC blank, "|" to a space, strip), as Wav2Vec2CTCTokenizer.convert_tokens_to_string does it.
# - tokenize(): the tokenizer call of cases/text_sst2/port_pre.py: transformers' slow BERT tokenizer
#   (lib/bert_wordpiece.py, copied verbatim; do_lower_case=True makes the upper-case transcript lower case), the vocabulary
#   module generated/vocab_bert_base_uncased.py, special tokens, truncation and padding to 128.
# - glue(): both in one call (the codon_diff entry); the query calls transcribe() and tokenize() as two UDFs, so that the
#   transcript stays a field for the post UDF.
import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_bert_base_uncased import VOCAB

CTC_VOCAB = ["<pad>", "<s>", "</s>", "<unk>", "|", "E", "T", "A", "O", "N", "I", "H", "S", "R", "D", "L", "U", "M", "W",
             "C", "F", "G", "Y", "P", "B", "V", "K", "'", "X", "J", "Q", "Z"]
CTC_PAD = 0
WORD_DELIMITER = 4

MAX_LENGTH = 128
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=True)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def transcribe(data):
    logits = np.frombuffer(data, dtype=np.float32).reshape(-1, len(CTC_VOCAB))
    predicted_ids = logits.argmax(axis=-1)
    chars = []
    previous = -1
    for index in predicted_ids:
        token = int(index)
        if token != previous and token != CTC_PAD:
            chars.append(" " if token == WORD_DELIMITER else CTC_VOCAB[token])
        previous = token
    return "".join(chars).strip()


def tokenize(text):
    tokens = []
    for word in basic.tokenize(text):
        tokens.extend(wordpiece.tokenize(word))
    ids = [IDS["[CLS]"]] + [IDS[token] for token in tokens[: MAX_LENGTH - 2]] + [IDS["[SEP]"]]
    mask = [1] * len(ids) + [0] * (MAX_LENGTH - len(ids))
    ids = ids + [IDS["[PAD]"]] * (MAX_LENGTH - len(ids))
    return np.array(ids + mask, dtype=np.float32).tobytes()


def glue(data):
    return tokenize(transcribe(data))
