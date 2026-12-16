# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: sorted(s.lower().split(), key=lambda w: (-len(w), w))


def udf(s, t, n, x):
    return "\x1e".join(sorted(s.lower().split(), key=lambda w: (-len(w), w)))
