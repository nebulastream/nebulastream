# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.expandtabs(n % 9)


def udf(s, t, n, x):
    return s.expandtabs(n % 9)
