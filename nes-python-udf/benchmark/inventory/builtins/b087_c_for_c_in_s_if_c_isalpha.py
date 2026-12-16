# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: [c for c in s if c.isalpha()]


def udf(s, t, n, x):
    return "\x1e".join([c for c in s if c.isalpha()])
