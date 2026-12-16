# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: n // -7


def udf(s, t, n, x):
    return n // -7
