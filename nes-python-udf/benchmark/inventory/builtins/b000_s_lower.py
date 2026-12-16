# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.lower()


def udf(s, t, n, x):
    return s.lower()
