# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: math.isinf(x)
import math


def udf(s, t, n, x):
    return math.isinf(x)
