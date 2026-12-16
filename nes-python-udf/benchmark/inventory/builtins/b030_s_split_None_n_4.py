# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.split(None, n % 4)


def udf(s, t, n, x):
    return "\x1e".join(s.split(None, n % 4))
