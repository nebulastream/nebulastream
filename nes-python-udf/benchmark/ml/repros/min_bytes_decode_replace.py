# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["x"]]
# bytes.decode / bytearray.decode with errors="replace" (or "ignore"): the compat plugin
# (codon-plugins/compat/codon/nes_compat.codon, bytes.decode) raises ValueError("bytes.decode only supports strict
# UTF-8") for every errors value other than "strict", also on valid UTF-8. GPT-2's encoder.py (lib/gpt2_bpe.py,
# Encoder.decode) decodes with errors="replace", as the byte-level decoders of tokenizers do; a byte-level BPE decode
# of model output can end inside a multi-byte character (cases/chain_whisper/port_post.py writes the decoding out).
# CPython: ab|a�|�� (as characters: "ab", "a" + U+FFFD, two U+FFFD)


def f(text):
    return "|".join([bytearray([97, 98]).decode("utf-8", errors="replace"),
                     bytearray([97, 0xE2, 0x82]).decode("utf-8", errors="replace"),
                     bytes([0xFF, 0xC0]).decode("utf-8", errors="replace")])
