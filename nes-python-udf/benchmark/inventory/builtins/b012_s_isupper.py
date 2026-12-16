# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: s.isupper()


def udf(s, t, n, x):
    return s.isupper()
