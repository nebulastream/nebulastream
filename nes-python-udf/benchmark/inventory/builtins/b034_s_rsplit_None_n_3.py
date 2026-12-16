# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.rsplit(None, n % 3)


def udf(s, t, n, x):
    return "\x1e".join(s.rsplit(None, n % 3))
