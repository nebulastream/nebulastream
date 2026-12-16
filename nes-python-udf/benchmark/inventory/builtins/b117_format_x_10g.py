# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: format(x, '.10g')


def udf(s, t, n, x):
    return format(x, '.10g')
