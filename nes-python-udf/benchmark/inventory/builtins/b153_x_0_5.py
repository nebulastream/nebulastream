# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: x ** 0.5


def udf(s, t, n, x):
    return x ** 0.5
