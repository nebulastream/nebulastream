# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: f'{n:x}'


def udf(s, t, n, x):
    return f'{n:x}'
