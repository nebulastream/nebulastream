# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: x == int(x)


def udf(s, t, n, x):
    return x == int(x)
