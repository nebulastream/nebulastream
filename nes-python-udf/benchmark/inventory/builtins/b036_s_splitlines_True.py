# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.splitlines(True)


def udf(s, t, n, x):
    return "\x1e".join(s.splitlines(True))
