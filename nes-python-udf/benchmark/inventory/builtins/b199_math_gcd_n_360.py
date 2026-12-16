# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: math.gcd(n, 360)
import math


def udf(s, t, n, x):
    return math.gcd(n, 360)
