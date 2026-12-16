# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: '%d|%s' % (n, s)


def udf(s, t, n, x):
    return '%d|%s' % (n, s)
