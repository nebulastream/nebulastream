# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: max(n, -n, 7)


def udf(s, t, n, x):
    return max(n, -n, 7)
