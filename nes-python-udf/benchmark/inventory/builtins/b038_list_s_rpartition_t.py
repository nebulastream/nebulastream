# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: list(s.rpartition(t))


def udf(s, t, n, x):
    return "\x1e".join(list(s.rpartition(t)))
