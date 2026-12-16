# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.rstrip()


def udf(s, t, n, x):
    return s.rstrip()
