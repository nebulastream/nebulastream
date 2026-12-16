# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: max(x, 0.0)


def udf(s, t, n, x):
    return max(x, 0.0)
