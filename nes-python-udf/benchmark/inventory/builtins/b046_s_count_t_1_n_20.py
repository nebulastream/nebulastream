# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: s.count(t, 1, n % 20)


def udf(s, t, n, x):
    return s.count(t, 1, n % 20)
