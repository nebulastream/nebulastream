# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: math.modf(x)[0]
import math


def udf(s, t, n, x):
    return math.modf(x)[0]
