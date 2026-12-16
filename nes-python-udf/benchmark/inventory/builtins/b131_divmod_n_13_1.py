# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: divmod(n, -13)[1]


def udf(s, t, n, x):
    return divmod(n, -13)[1]
