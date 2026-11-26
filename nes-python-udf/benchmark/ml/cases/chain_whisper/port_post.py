# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=openai/whisper-tiny level=port stage=post
# processor.batch_decode(predicted_ids, skip_special_tokens=True) without transformers: Whisper's tokenizer is GPT-2's
# byte-level BPE with added tokens. Decoding needs no merges: the decode() of GPT-2's encoder.py (lib/gpt2_bpe.py, copied
# verbatim) maps the ids to their byte-level strings and the strings to UTF-8 bytes, decoded with errors="replace" (as
# the byte-level decoder of the tokenizers library). Codon's bytes.decode supports only errors="strict" (the compat
# plugin raises ValueError otherwise), so the last step of Encoder.decode is written out here: decode_utf8_replace()
# follows CPython's "replace" (one U+FFFD per maximal invalid subpart, Unicode 3.9 / Table 3-7; repros/
# min_bytes_decode_replace.py). The vocabulary (ids 0..50256 of vocab.json) is generated/vocab_whisper.py, made by
# prepare.py. skip_special_tokens drops the added tokens: <|endoftext|> (50257) and all ids after it (language, task,
# timestamp tokens; WhisperTokenizer.decode also drops the timestamp tokens), so every id >= len(vocabulary) is skipped.
# The input is the output of the whisper_loop model: the token ids [1, 64] as float32, padded with <|endoftext|>.
import numpy as np

from gpt2_bpe import Encoder
from vocab_whisper import VOCAB

NO_MERGES: list[tuple[str, str]] = []  # decoding uses no merges
encoder = Encoder(encoder={token: index for index, token in enumerate(VOCAB.split("\n"))}, bpe_merges=NO_MERGES)


REPLACEMENT = chr(0xFFFD)


def decode_utf8_replace(data):
    """bytes(data).decode("utf-8", errors="replace") for a list of byte values."""
    chars = []
    i = 0
    while i < len(data):
        b = data[i]
        if b < 0x80:
            chars.append(chr(b))
            i += 1
            continue
        # the number of continuation bytes, the range of the first one, and the bits of the lead byte
        if 0xC2 <= b <= 0xDF:
            need, lo, hi, code = 1, 0x80, 0xBF, b & 0x1F
        elif b == 0xE0:
            need, lo, hi, code = 2, 0xA0, 0xBF, b & 0x0F
        elif 0xE1 <= b <= 0xEC or 0xEE <= b <= 0xEF:
            need, lo, hi, code = 2, 0x80, 0xBF, b & 0x0F
        elif b == 0xED:
            need, lo, hi, code = 2, 0x80, 0x9F, b & 0x0F
        elif b == 0xF0:
            need, lo, hi, code = 3, 0x90, 0xBF, b & 0x07
        elif 0xF1 <= b <= 0xF3:
            need, lo, hi, code = 3, 0x80, 0xBF, b & 0x07
        elif b == 0xF4:
            need, lo, hi, code = 3, 0x80, 0x8F, b & 0x07
        else:
            chars.append(REPLACEMENT)
            i += 1
            continue
        j = i + 1
        while need > 0 and j < len(data) and lo <= data[j] <= hi:
            code = (code << 6) | (data[j] & 0x3F)
            j += 1
            need -= 1
            lo, hi = 0x80, 0xBF
        chars.append(chr(code) if need == 0 else REPLACEMENT)
        i = j
    return "".join(chars)


def post(data):
    predicted_ids = np.frombuffer(data, dtype=np.float32).astype(np.int64)
    # Encoder.decode(), with its last line as decode_utf8_replace()
    tokens = [int(i) for i in predicted_ids if i < len(encoder.decoder)]
    text = "".join([encoder.decoder[token] for token in tokens])
    return decode_utf8_replace([encoder.byte_decoder[c] for c in text])
