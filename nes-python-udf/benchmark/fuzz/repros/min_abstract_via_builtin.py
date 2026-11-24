# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [42]]
# The pattern of ipaddress._BaseAddress: the base class reaches the abstract classmethod _fmt only through str(self).
class Base:
    def __str__(self):
        return self._fmt(self.n)

    def __repr__(self):
        return "%s(%r)" % (self.__class__.__name__, str(self))


class Hex(Base):
    def __init__(self, n):
        self.n = n

    @classmethod
    def _fmt(cls, n):
        return hex(n)


def udf(n):
    return repr(Hex(n)) + " " + str(Hex(n))
