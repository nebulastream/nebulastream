# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: chr(n % 1114112)


def udf(s, t, n, x):
    return chr(n % 1114112)
