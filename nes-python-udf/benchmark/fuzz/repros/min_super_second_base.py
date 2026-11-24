# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [42]]
# The pattern of ipaddress.IPv6Address: super().__str__() finds __str__ in the second base class.
class Mixin:
    def kind(self):
        return "v6"


class Base:
    def __init__(self, n: int):
        self.n = n

    def __str__(self):
        return "n=" + str(self.n)


class Addr(Mixin, Base):
    def __init__(self, n):
        super().__init__(n)

    def __str__(self):
        return super().__str__() + " " + self.kind()


def udf(n):
    return str(Addr(n))
