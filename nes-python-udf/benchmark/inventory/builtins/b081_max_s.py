# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: max(s)


def udf(s, t, n, x):
    return max(s)
