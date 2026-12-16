# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s[1:-1:2]


def udf(s, t, n, x):
    return s[1:-1:2]
