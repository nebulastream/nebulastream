# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.ljust(n % 30, '.')


def udf(s, t, n, x):
    return s.ljust(n % 30, '.')
