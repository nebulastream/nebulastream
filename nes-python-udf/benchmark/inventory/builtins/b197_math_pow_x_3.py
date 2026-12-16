# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: math.pow(x, 3)
import math


def udf(s, t, n, x):
    return math.pow(x, 3)
