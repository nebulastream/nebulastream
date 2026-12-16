# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: round(x, -2)


def udf(s, t, n, x):
    return round(x, -2)
