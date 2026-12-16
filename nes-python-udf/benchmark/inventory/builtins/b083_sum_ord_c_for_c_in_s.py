# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: sum(ord(c) for c in s)


def udf(s, t, n, x):
    return sum(ord(c) for c in s)
