# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: abs(x)


def udf(s, t, n, x):
    return abs(x)
