# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: ''.join(list(dict.fromkeys(s)))


def udf(s, t, n, x):
    return ''.join(list(dict.fromkeys(s)))
