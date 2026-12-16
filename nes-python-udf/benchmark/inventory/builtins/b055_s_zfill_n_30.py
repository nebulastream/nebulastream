# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.zfill(n % 30)


def udf(s, t, n, x):
    return s.zfill(n % 30)
