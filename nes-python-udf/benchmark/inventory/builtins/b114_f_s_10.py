# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: f'{s:>10}'


def udf(s, t, n, x):
    return f'{s:>10}'
