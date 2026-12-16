# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: s.find(t, -3)


def udf(s, t, n, x):
    return s.find(t, -3)
