# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: s.split(t, n % 5 - 1)


def udf(s, t, n, x):
    return "\x1e".join(s.split(t, n % 5 - 1))
