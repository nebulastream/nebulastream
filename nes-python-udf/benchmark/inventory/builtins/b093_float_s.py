# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: float(s)


def udf(s, t, n, x):
    return float(s)
