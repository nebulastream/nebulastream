# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: str(x == x)


def udf(s, t, n, x):
    return str(x == x)
