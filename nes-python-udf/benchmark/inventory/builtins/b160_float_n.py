# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: float(n)


def udf(s, t, n, x):
    return float(n)
