# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: bool(s)


def udf(s, t, n, x):
    return bool(s)
