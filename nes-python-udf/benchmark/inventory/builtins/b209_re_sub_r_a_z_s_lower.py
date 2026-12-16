# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: re.sub(r'[^a-z]', '', s.lower())
import re


def udf(s, t, n, x):
    return re.sub(r'[^a-z]', '', s.lower())
