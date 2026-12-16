# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: math.trunc(x)
import math


def udf(s, t, n, x):
    return math.trunc(x)
