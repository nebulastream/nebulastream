# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: ''.join(sorted(set(s)))


def udf(s, t, n, x):
    return ''.join(sorted(set(s)))
