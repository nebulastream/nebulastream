# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [42]]
# The pattern of ipaddress.IPv6Address.__str__: super().__str__() runs _BaseAddress.__str__, which reads the abstract
# classmethod _fmt of the subclass.
class Mixin:
    @classmethod
    def _fmt(cls, n):
        return hex(n)


class Base:
    def __str__(self):
        return self._fmt(self.n)


class Addr(Mixin, Base):
    def __init__(self, n):
        self.n = n

    def __str__(self):
        return "<" + super().__str__() + ">"


def udf(n):
    return str(Addr(n))
