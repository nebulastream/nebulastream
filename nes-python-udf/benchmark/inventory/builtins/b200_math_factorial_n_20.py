# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=INT64
# expression: math.factorial(n % 20)
import math


def udf(s, t, n, x):
    return math.factorial(n % 20)
