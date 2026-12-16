# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: s.index(t)


def udf(s, t, n, x):
    return s.index(t)
