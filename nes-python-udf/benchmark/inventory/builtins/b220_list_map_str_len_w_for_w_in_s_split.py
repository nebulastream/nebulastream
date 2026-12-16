# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: list(map(str, [len(w) for w in s.split()]))


def udf(s, t, n, x):
    return "\x1e".join(list(map(str, [len(w) for w in s.split()])))
