# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: len(s)


def udf(s, t, n, x):
    return len(s)
