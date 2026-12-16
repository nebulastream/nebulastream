# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: round(n, -2)


def udf(s, t, n, x):
    return round(n, -2)
