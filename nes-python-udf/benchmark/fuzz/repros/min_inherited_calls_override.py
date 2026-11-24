# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [42]]
# The pattern of ipaddress.IPv6Address: the inherited __repr__ calls str(self), which Python dispatches to the
# subclass's own __str__.
class Base:
    def __str__(self):
        return "base"

    def __repr__(self):
        return "R(" + str(self) + ")"

    def describe(self):
        return self.name() + "!"

    def name(self):
        return "base"


class Sub(Base):
    def __init__(self, n):
        self.n = n

    def __str__(self):
        return "sub" + str(self.n)

    def name(self):
        return "sub"


def udf(n):
    return repr(Sub(n)) + " " + Sub(n).describe() + " " + repr(Base()) + " " + Base().describe()
