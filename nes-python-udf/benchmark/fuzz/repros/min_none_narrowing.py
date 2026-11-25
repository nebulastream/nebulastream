# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["abc"], [""], ["xyz q"], ["##"]]
# Narrowing after a None test, parameters whose default is None, and empty containers whose element type no use fixed
# (the patterns of transformers' BERT tokenizer).


def longest_prefix(word, vocab):
    # `x = None` ... `if x is None: break` ... `parts.append(x)`: parts is a list of str.
    parts = []
    start = 0
    while start < len(word):
        end = len(word)
        found = None
        while start < end:
            if word[start:end] in vocab:
                found = word[start:end]
                break
            end -= 1
        if found is None:
            break
        parts.append(found)
        start = end
    out = ["<s>"]
    out.extend(parts)
    return out


def describe(x=None):
    # `if x is not None:` narrows in the body; x is rebound in the body, after which the original x is used.
    result = "none"
    if x is not None:
        result = x.upper()
        x = None
        if x is None:
            result += "!"
    return result


def closure_keeps_optional(s):
    # A nested function mentions value: no narrowing (it would see a later rebinding in Python).
    value = None
    if s:
        value = s
    if value is None:
        return "empty"

    def show():
        return "[" + str(value) + "]"

    return show()


class Basic:
    def __init__(self, never_split=None, strip_accents=None):
        if never_split is None:
            never_split = []
        self.never_split = set(never_split)
        self.strip_accents = strip_accents

    def tokens(self, text):
        out = []
        for token in text.split():
            # never_split is an empty set whose element type no use fixed; strip_accents is always None.
            if token not in self.never_split and self.strip_accents is not False:
                out.append(token.lower())
        return out


def optional_default(s, sep=None):
    # The caller passes an Optional[str]: the None test runs at run time.
    if sep is None:
        sep = ","
    return sep.join(s)


def udf(s):
    maybe = s if s else None
    return "|".join([
        str(longest_prefix(s, {"a", "ab", "abc", "x", "xy", "#"})),
        describe(s if s else None),
        describe(),
        closure_keeps_optional(s),
        str(Basic().tokens(s + " Hello")),
        optional_default(["a", "b"], maybe),
    ])
