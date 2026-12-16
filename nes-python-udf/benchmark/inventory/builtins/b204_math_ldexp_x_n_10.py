# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: math.ldexp(x, n % 10)
import math


def udf(s, t, n, x):
    return math.ldexp(x, n % 10)
