# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: str(n / 7)


def udf(s, t, n, x):
    return str(n / 7)
