# codon-fuzz: entry=udf args=INT64 returns=INT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[1], [2]]


def udf(x):
    y = x + 1
    import random
    return y + random.randint(0, 0)
