# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: min(x, float('nan'))


def udf(s, t, n, x):
    return min(x, float('nan'))
