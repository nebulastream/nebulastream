# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.removesuffix(t)


def udf(s, t, n, x):
    return s.removesuffix(t)
