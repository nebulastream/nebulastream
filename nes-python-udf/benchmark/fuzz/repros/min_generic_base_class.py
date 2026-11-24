# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [7], [-3]]
class Box[T]:
    value: T

    def __init__(self, value: T):
        self.value = value

    def get(self) -> T:
        return self.value


class Labeled[U](Box[U]):
    def label(self) -> str:
        return "<" + str(self.get()) + ">"


class Named[T]:
    def name(self) -> str:
        return "named"


class Pair[U](Named[U]):
    def both(self) -> str:
        return self.name() + " pair"


def udf(n):
    return Labeled[int](n).label() + " " + Labeled[str](str(n * 2)).label() + " " + Pair[int]().both()
