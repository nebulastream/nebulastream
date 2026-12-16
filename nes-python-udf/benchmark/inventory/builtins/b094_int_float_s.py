# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: int(float(s))


def udf(s, t, n, x):
    return int(float(s))
