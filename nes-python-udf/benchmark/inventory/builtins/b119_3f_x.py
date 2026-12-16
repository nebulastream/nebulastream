# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: '%.3f' % x


def udf(s, t, n, x):
    return '%.3f' % x
