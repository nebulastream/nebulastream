# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: round(x)


def udf(s, t, n, x):
    return round(x)
