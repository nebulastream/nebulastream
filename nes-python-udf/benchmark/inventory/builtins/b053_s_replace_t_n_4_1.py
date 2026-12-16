# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.replace(t, '#', n % 4 - 1)


def udf(s, t, n, x):
    return s.replace(t, '#', n % 4 - 1)
