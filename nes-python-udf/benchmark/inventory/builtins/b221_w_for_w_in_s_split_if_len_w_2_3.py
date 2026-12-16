# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: [w for w in s.split() if len(w) > 2][:3]


def udf(s, t, n, x):
    return "\x1e".join([w for w in s.split() if len(w) > 2][:3])
