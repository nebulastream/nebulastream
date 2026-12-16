# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: s.isalpha()


def udf(s, t, n, x):
    return s.isalpha()
