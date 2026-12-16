# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=FLOAT64
# expression: float('-0.0') + x


def udf(s, t, n, x):
    return float('-0.0') + x
