# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: math.atan2(x, n)
import math


def udf(s, t, n, x):
    return math.atan2(x, n)
