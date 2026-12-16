# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: x / (n % 3)


def udf(s, t, n, x):
    return x / (n % 3)
