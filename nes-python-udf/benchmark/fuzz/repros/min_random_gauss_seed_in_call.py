# codon-fuzz: entry=udf args=INT64 returns=FLOAT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [2], [1], [3], [1]]
# random.seed drops the number that random.gauss kept, so a call that seeds has the same result each time.
import random


def udf(x: int) -> float:
    random.seed(x)
    return random.gauss(0.0, 1.0)
