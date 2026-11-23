# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[5], [-2]]
class Base:
    def val(self):
        return 0

    def show(self):
        return "v=" + str(self.val())


class A(Base):
    def __init__(self, x):
        self._x = x

    def val(self):
        return self._x


def udf(n):
    a = A(n)
    return str(a.val()) + "|" + a.show()
