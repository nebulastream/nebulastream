# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: int(x)


def udf(s, t, n, x):
    return int(x)
