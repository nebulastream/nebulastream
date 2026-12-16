# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.center(n % 30, '*')


def udf(s, t, n, x):
    return s.center(n % 30, '*')
