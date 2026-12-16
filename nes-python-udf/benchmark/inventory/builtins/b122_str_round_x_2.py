# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: str(round(x, 2))


def udf(s, t, n, x):
    return str(round(x, 2))
