# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: s == t.lower()


def udf(s, t, n, x):
    return s == t.lower()
