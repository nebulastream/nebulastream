# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: '{}-{}'.format(s, n)


def udf(s, t, n, x):
    return '{}-{}'.format(s, n)
