# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: pow(n % 1000, 3, 97)


def udf(s, t, n, x):
    return pow(n % 1000, 3, 97)
