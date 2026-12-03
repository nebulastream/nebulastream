# codon-fuzz: entry=udf args=INT64 returns=FLOAT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [0], [0], [0], [0]]
# The module calls random.gauss once while it loads, so the kept second number exists when the first call starts. When NES restored it
# before each call, every call returned the same number.
import random

random.seed(42)
FIRST = random.gauss(0.0, 1.0)


def udf(x: int) -> float:
    return x + FIRST + random.gauss(0.0, 1.0)
