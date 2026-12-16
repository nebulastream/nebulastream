# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: str(n).isdigit()


def udf(s, t, n, x):
    return str(n).isdigit()
