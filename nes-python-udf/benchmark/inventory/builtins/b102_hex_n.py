# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: hex(n)


def udf(s, t, n, x):
    return hex(n)
