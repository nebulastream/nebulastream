# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a:b"]]
def split(p, s):
    h, _, t = s.partition(":")
    return h, t


class Pair:
    def __init__(self, s: str):
        self.head = split(self, s)[0]


def udf(s):
    return Pair(s).head
