# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: repr(x)


def udf(s, t, n, x):
    return repr(x)
