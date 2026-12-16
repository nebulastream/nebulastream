# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: (n % 1000) << 20


def udf(s, t, n, x):
    return (n % 1000) << 20
