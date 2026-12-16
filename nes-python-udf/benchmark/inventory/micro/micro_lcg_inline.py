def udf(x):
    h = x
    for _ in range(100):
        h = (h * 1103515245 + 12345) % 2147483648
    return h
