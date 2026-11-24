# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a:b"], ["xy"]]
class Pair:
    def __init__(self, s: str):
        self.head = Pair._split(s)[0]
        self.tail = self._split(s)[1]

    @classmethod
    def _split(cls, s):
        h, _, t = s.partition(":")
        return h, t

    @classmethod
    def make(cls, s):
        return cls(s)


def udf(s):
    p = Pair.make(s)
    return p.head + "|" + p.tail
