# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s[::n % 4 - 2]


def udf(s, t, n, x):
    return s[::n % 4 - 2]
