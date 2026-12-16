# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: n == n % 1000


def udf(s, t, n, x):
    return n == n % 1000
