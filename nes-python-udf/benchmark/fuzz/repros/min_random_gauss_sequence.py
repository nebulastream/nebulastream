# codon-fuzz: entry=udf args=INT64 returns=FLOAT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5]]
# random.gauss makes two numbers at a time and keeps the second one for the next call. The kept number is state of the generator:
# NES must not reset it before a call, as it must not reset the generator. The sequence of a seeded generator is then CPython's.
import random

random.seed(42)


def udf(x: int) -> float:
    return x + random.gauss(0.0, 2.0)
