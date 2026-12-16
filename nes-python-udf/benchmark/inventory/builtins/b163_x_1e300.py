# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: x * 1e300


def udf(s, t, n, x):
    return x * 1e300
