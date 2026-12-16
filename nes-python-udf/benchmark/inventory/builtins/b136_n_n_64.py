# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: n >> (n % 64)


def udf(s, t, n, x):
    return n >> (n % 64)
