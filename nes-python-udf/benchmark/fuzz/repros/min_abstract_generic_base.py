# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [42]]
class Base:
    def __init__(self, n):
        self.n = n

    def __str__(self):
        return self._fmt(self.n)



class Hex(Base):
    def _fmt(self, n):
        return hex(n)


def udf(n):
    return str(Hex(n))
