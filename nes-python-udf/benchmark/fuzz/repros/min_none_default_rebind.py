# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a b"], [""], ["x"]]


class Splitter:
    def __init__(self, lower=True, never_split=None, strip=None):
        if never_split is None:
            never_split = []
        self.never_split = set(never_split)
        self.lower = lower
        self.strip = strip

    def split(self, text, never_split=None):
        never_split = self.never_split.union(set(never_split)) if never_split else self.never_split
        return [w for w in text.split() if w not in never_split]


def join(parts, sep=None):
    if sep is None:
        sep = ","
    return sep.join(parts)


def udf(s):
    a = Splitter(never_split=["b"])
    b = Splitter()
    return join(a.split(s)) + "|" + join(b.split(s, never_split=["x"]), "-") + "|" + str(b.strip)
