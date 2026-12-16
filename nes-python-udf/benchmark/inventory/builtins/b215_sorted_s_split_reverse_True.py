# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: sorted(s.split(), reverse=True)


def udf(s, t, n, x):
    return "\x1e".join(sorted(s.split(), reverse=True))
