# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15]]
# base64 decoding in the compat base64 module: per seed, encoded
# data of all lengths 0..40, with newlines every 4 to 76 characters, with characters outside the alphabet, with padding
# at every position, truncated, the URL-safe alphabet, altchars, and validate=True; each result or error message.
# 2026-11-26: diff against CPython 3.14 on malformed input only (CPython 3.13+ binascii: "Excess padding not allowed",
# an error for data after the padding; Codon decodes or reports another error). The table fast path gives the same output
# (all 20800 results identical to the decoder before it); in NES queries it halves the audio_wav2vec2 pre.
import base64

ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=-_ \n!*"


def attempt(text, mode):
    try:
        if mode == 0:
            return base64.b64decode(text).hex()
        if mode == 1:
            return base64.b64decode(text, validate=True).hex()
        if mode == 2:
            return base64.urlsafe_b64decode(text).hex()
        return base64.b64decode(text, altchars=b"-_").hex()
    except ValueError as e:
        return "E:" + str(e)


def f(seed):
    state = seed * 2654435761 + 12345
    out = []
    for length in range(41):
        data = bytes([(i * 37 + seed * 11 + length) % 256 for i in range(length)])
        encoded = base64.b64encode(data).decode()
        variants = [encoded, encoded.rstrip("="), encoded[:-1] if encoded else ""]
        # newlines every k characters
        k = 4 + (seed * 7 + length) % 73
        variants.append("\n".join(encoded[i:i + k] for i in range(0, len(encoded), k)))
        # random edits: replace one character by one from ALPHABET (padding, junk, space, URL-safe characters)
        for _ in range(3):
            state = (state * 1103515245 + 12345) % 2147483648
            if encoded:
                pos = state % len(encoded)
                ch = ALPHABET[(state // 7) % len(ALPHABET)]
                variants.append(encoded[:pos] + ch + encoded[pos + 1:])
        variants.append(encoded.replace("+", "-").replace("/", "_"))
        for text in variants:
            for mode in range(4):
                out.append(attempt(text, mode))
    return "|".join(out)
