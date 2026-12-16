# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: f'{x:,.2f}'


def udf(s, t, n, x):
    return f'{x:,.2f}'
