# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: [k for k, v in sorted({c: s.count(c) for c in s}.items(), key=lambda kv: -kv[1])]


def udf(s, t, n, x):
    return "\x1e".join([k for k, v in sorted({c: s.count(c) for c in s}.items(), key=lambda kv: -kv[1])])
