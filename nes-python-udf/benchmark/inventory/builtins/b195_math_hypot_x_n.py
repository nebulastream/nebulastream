# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: math.hypot(x, n)
import math


def udf(s, t, n, x):
    return math.hypot(x, n)
