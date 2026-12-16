# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: s.startswith(t)


def udf(s, t, n, x):
    return s.startswith(t)
