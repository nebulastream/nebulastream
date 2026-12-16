# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: math.isclose(x, round(x))
import math


def udf(s, t, n, x):
    return math.isclose(x, round(x))
