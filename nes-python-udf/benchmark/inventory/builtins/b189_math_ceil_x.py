# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: math.ceil(x)
import math


def udf(s, t, n, x):
    return math.ceil(x)
