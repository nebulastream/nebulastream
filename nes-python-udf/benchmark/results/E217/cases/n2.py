import json


def lookup(d, key):
    if key in d:
        return d[key]
    return None


def f(text):
    d = json.loads(text)
    out = []
    for key in ("a", "b", "n", "t", "zz"):
        v = lookup(d, key)
        out.append(key + ":" + str(isinstance(v, bool)) + str(isinstance(v, int)) + str(isinstance(v, str))
                   + str(isinstance(v, list)) + str(v is None))
    return "|".join(out)
