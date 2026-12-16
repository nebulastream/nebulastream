# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: s.isnumeric()


def udf(s, t, n, x):
    return s.isnumeric()
