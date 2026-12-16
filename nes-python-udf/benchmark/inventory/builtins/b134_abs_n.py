# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: abs(n)


def udf(s, t, n, x):
    return abs(n)
