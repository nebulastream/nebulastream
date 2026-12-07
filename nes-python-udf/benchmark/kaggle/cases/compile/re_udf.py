# E175 compile-time case: a UDF that imports re.
import re


def f(x):
    return re.sub(r"[0-9]", "#", "id " + str(x))
