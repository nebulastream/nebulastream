# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: divmod(x, 1.5)[0]


def udf(s, t, n, x):
    return divmod(x, 1.5)[0]
