# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: s.rindex(t)


def udf(s, t, n, x):
    return s.rindex(t)
