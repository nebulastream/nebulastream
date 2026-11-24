# codon-fuzz: entry=udf args=INT64 returns=INT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [-7]]
TABLE = []


def _setup():
    for i in range(4):
        TABLE.append(i * i)


_setup()
del _setup


class _Helper:
    pass


del _Helper


def udf(n):
    return TABLE[n % 4] + n
