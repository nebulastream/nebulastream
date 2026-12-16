# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: t.join(s.split())


def udf(s, t, n, x):
    return t.join(s.split())
