# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: s.find(t, n % 10)


def udf(s, t, n, x):
    return s.find(t, n % 10)
