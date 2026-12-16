# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: math.frexp(x)[1]
import math


def udf(s, t, n, x):
    return math.frexp(x)[1]
