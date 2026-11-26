# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""SentencePiece Unigram tokenization as the fast tokenizers of transformers do it, in plain Python.

NES: own code (no pure-Python SentencePiece exists in transformers 5). It follows the Rust tokenizers library (the code
behind tokenizer.json): the Unigram model (Viterbi over the piece scores, unknown characters fused into one unk token),
the Precompiled normalizer (SentencePiece's normalization rules, here as a dict instead of the double-array trie), and
the Metaspace pre-tokenizer (spaces become U+2581, which starts each piece).

Known gaps against tokenizers:
- graphemes() approximates the Unicode grapheme clusters (UAX #29) with: an optional Prepend character, a character,
  then the combining marks (categories Mn, Me, Mc), U+0E33, U+0EB3, U+FF9E, U+FF9F, ZWNJ, ZWJ, emoji modifiers and tag
  characters that follow it, and CR LF. The Precompiled normalizer only uses clusters shorter than 6 UTF-8 bytes; the
  rules that are left out (Hangul syllable sequences, regional indicator pairs, emoji ZWJ sequences, Indic conjuncts)
  only join characters of 3 or 4 bytes, so they make clusters of 6 bytes or more, where the result is the same.
  unicodedata gives the categories of the Unicode version of the interpreter (CPython 3.12: 15.0), tokenizers those of
  its own (newer) version.
- Added tokens (for example "<s>" or "[MASK]" in the input text) are not split off before the model.

The character constants are made with chr(): Codon takes "\\u..." and "\\U..." escapes literally
(repros/min_unicode_escapes.py).
"""

import unicodedata

SPACE = chr(0x2581)  # The Metaspace replacement character.
UNK_PENALTY = 10.0  # Score of an unknown character below the lowest piece score (kUnkPenalty of SentencePiece).

# Unicode White_Space: Rust's char::is_whitespace and the \s of Oniguruma (tokenizers' regex engine). Python's
# str.isspace(), str.split() and the \s of re also take U+001C..U+001F.
WHITE_SPACE = "".join(chr(c) for c in [0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20, 0x85, 0xA0, 0x1680] +
                      list(range(0x2000, 0x200B)) + [0x2028, 0x2029, 0x202F, 0x205F, 0x3000])

# Grapheme_Cluster_Break=Prepend (Unicode 15.1).
PREPEND = {chr(c) for c in [0x0600, 0x0601, 0x0602, 0x0603, 0x0604, 0x0605, 0x06DD, 0x070F, 0x0890, 0x0891, 0x08E2,
                            0x0D4E, 0x110BD, 0x110CD, 0x111C2, 0x111C3, 0x1193F, 0x11941, 0x11A3A, 0x11A84, 0x11A85,
                            0x11A86, 0x11A87, 0x11A88, 0x11A89, 0x11D46, 0x11F02]}
# Grapheme_Cluster_Break=Extend or SpacingMark outside the categories Mn, Me and Mc (ZWNJ, ZWJ, Thai and Lao AM,
# halfwidth katakana sound marks).
EXTEND = {chr(c) for c in [0x0E33, 0x0EB3, 0x200C, 0x200D, 0xFF9E, 0xFF9F]}


def parse_charsmap(data):
    """The Precompiled normalizer's rules from "source\\0normalized\\0source\\0normalized..." (see prepare.py)."""
    items = data.split("\0")
    return {items[i]: items[i + 1] for i in range(0, len(items) - 1, 2)}


def _is_extend(char):
    code = ord(char)
    return unicodedata.category(char) in ("Mn", "Me", "Mc") or char in EXTEND or 0x1F3FB <= code <= 0x1F3FF or \
        0xE0020 <= code <= 0xE007F


def _is_control(char):
    category = unicodedata.category(char)
    return category in ("Cc", "Zl", "Zp") or (category == "Cf" and char not in PREPEND and not _is_extend(char))


def graphemes(text):
    """The text split into (approximate) extended grapheme clusters."""
    clusters = []
    start = 0
    for i in range(1, len(text) + 1):
        if i < len(text):
            previous, char = text[i - 1], text[i]
            if previous == "\r" and char == "\n":
                continue
            if not _is_control(previous) and not _is_control(char) and (_is_extend(char) or previous in PREPEND):
                continue
        clusters.append(text[start:i])
        start = i
    return clusters


class PrecompiledNormalizer:
    """The Precompiled normalizer of tokenizers (SentencePiece's precompiled_charsmap, e.g. nmt_nfkc)."""

    def __init__(self, charsmap):
        self.charsmap = charsmap
        self.max_source_length = max(len(source) for source in charsmap)

    def transform(self, chunk):
        """The normalized form of the shortest prefix of chunk that has a rule (common_prefix_search()[0]), or None."""
        for end in range(1, min(len(chunk), self.max_source_length) + 1):
            prefix = chunk[:end]
            if prefix in self.charsmap:
                return self.charsmap[prefix]
        return None

    def normalize(self, text):
        # As tokenizers: a whole cluster shorter than 6 bytes is replaced by the rule of its shortest prefix; else each
        # character on its own.
        out = []
        for grapheme in graphemes(text):
            if len(grapheme.encode("utf-8")) < 6:
                normalized = self.transform(grapheme)
                if normalized is not None:
                    out.append(normalized)
                    continue
            for char in grapheme:
                normalized = self.transform(char)
                out.append(char if normalized is None else normalized)
        return "".join(out)


def metaspace(text, prepend=True):
    """The Metaspace pre-tokenizer (prepend_scheme "always", split): spaces become U+2581, which starts each chunk."""
    if not text:
        return []
    text = text.replace(" ", SPACE)
    if prepend and not text.startswith(SPACE):
        text = SPACE + text
    chunks = []
    start = 0
    for i in range(1, len(text)):
        if text[i] == SPACE:
            chunks.append(text[start:i])
            start = i
    if text:
        chunks.append(text[start:])
    return chunks


class UnigramModel:
    """The Unigram model: the segmentation of a chunk with the highest sum of piece scores (Viterbi)."""

    def __init__(self, pieces, scores, unk_id):
        self.piece_ids = {piece: i for i, piece in enumerate(pieces)}
        self.scores = scores
        self.unk_id = unk_id
        self.unk_score = min(scores) - UNK_PENALTY
        self.max_piece_length = max(len(piece) for piece in pieces)

    def encode(self, text):
        """The piece ids of text. Consecutive unknown characters give one unk id."""
        n = len(text)
        best_score = [0.0] * (n + 1)
        best_start = [-1] * (n + 1)  # start of the last piece of the best path that ends at a position
        best_id = [-1] * (n + 1)
        for start in range(n):
            has_single_char_piece = False
            for end in range(start + 1, min(n, start + self.max_piece_length) + 1):
                piece_id = self.piece_ids.get(text[start:end], -1)
                if piece_id < 0:
                    continue
                if end == start + 1:
                    has_single_char_piece = True
                score = best_score[start] + self.scores[piece_id]
                if best_start[end] < 0 or score > best_score[end]:
                    best_score[end], best_start[end], best_id[end] = score, start, piece_id
            if not has_single_char_piece:
                score = best_score[start] + self.unk_score
                if best_start[start + 1] < 0 or score > best_score[start + 1]:
                    best_score[start + 1], best_start[start + 1], best_id[start + 1] = score, start, self.unk_id
        ids = []
        end = n
        while end > 0:
            if not (best_id[end] == self.unk_id and ids and ids[-1] == self.unk_id):
                ids.append(best_id[end])
            end = best_start[end]
        ids.reverse()
        return ids
