def udf(x):
    return "-".join(sorted([x[i:i + 4] for i in range(0, len(x), 4)]))
