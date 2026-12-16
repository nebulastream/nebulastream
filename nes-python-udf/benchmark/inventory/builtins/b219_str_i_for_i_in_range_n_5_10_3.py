# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: [str(i) for i in range(n % 5, 10, 3)]


def udf(s, t, n, x):
    return "\x1e".join([str(i) for i in range(n % 5, 10, 3)])
