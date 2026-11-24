# codon-fuzz: entry=udf args=VARSIZED returns=INT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["1.2.3"]]
class A:
    def __init__(self, s):
        if isinstance(s, int):
            self._ip = s
            return
        self._ip = self._from(s)

    @classmethod
    def _from(cls, s):
        return sum([cls._oct(o) for o in s.split(".")])

    @classmethod
    def _oct(cls, o):
        return int(o)


def udf(s):
    return A(s)._ip
