# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: ''.join(reversed(s))


def udf(s, t, n, x):
    return ''.join(reversed(s))
