# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: [w.capitalize() for w in s.split(' ')]


def udf(s, t, n, x):
    return "\x1e".join([w.capitalize() for w in s.split(' ')])
