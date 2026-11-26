# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["x"]]
# Escapes in str literals: Codon decodes \xHH (above \x7f as a raw byte, not the character), \0 (octal) and \t, but
# takes all "\u" and "\U" escapes literally (a 6 or 10 character string of the backslash, the letter and the digits;
# codon/parser/common.cpp unescape() has no case for them). json.dumps writes control characters as \u00XX, so a
# generated module with json.dumps literals is wrong in Codon (cases/text_langid: the "\u0000" separators of the
# normalizer rules), and so is a constant like "\u2581" (lib/sentencepiece_unigram.py: the Metaspace character).
# CPython: 1:0|1:1|1:31|1:127|1:128|1:233|1:9601|1:128512|1:917536|1:1|1:0|1:9


def f(text):
    items = ["\u0000", "\u0001", "\u001f", "\u007f", "\u0080", "\u00e9", "\u2581", "\U0001F600", "\U000e0020", "\x01",
             "\0", "\t"]
    return "|".join(str(len(s)) + ":" + ",".join(str(ord(c)) for c in s) for s in items)
