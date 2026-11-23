# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["ab"], [""]]


class Holder:
    def __init__(self, s):
        if not s:
            raise ValueError("empty: %s" % self)
        self.s = s
        self.n = self.measure()

    def measure(self):
        return len(self.s)

    def __str__(self):
        return "Holder"


def udf(s):
    try:
        return str(Holder(s).n)
    except ValueError as e:
        return "ValueError:" + str(e)
