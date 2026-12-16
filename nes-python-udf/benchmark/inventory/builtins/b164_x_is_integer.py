# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: x.is_integer()


def udf(s, t, n, x):
    return x.is_integer()
