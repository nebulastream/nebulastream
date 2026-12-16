# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: int(s.strip() or '0')


def udf(s, t, n, x):
    return int(s.strip() or '0')
