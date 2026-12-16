# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: int(n / 3)


def udf(s, t, n, x):
    return int(n / 3)
