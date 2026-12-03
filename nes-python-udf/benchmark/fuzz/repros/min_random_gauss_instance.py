# codon-fuzz: entry=udf args=INT64 returns=FLOAT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [2], [3], [42]]
# A random.Random object of the UDF has its own generator and its own kept number; the generator of the module does not change it.
import random


def udf(seed: int) -> float:
    a = random.Random(seed)
    b = random.Random(seed + 1)
    first = a.gauss(0.0, 1.0)
    state = a.getstate()
    second = a.gauss(0.0, 1.0)
    random.gauss(0.0, 1.0)
    other = b.gauss(0.0, 1.0) + b.gauss(0.0, 1.0)
    a.setstate(state)
    return first + 10.0 * second + 100.0 * other + 1000.0 * a.gauss(0.0, 1.0) + 10000.0 * a.gauss(0.0, 1.0)
