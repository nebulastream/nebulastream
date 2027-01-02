import json


def first_email(d):
    if "email" in d:
        return d["email"]
    return None


def f(text):
    d = json.loads(text)
    out = []
    e = first_email(d)
    out.append(str(e))
    out.append(str(e is None))
    out.append(str(e == None))
    out.append(str(e == "a@b.c"))
    try:
        out.append(e.lower())
    except AttributeError as err:
        out.append("AttributeError " + str(err))
    x = None
    if "n" in d:
        x = d["n"]
    out.append(str(x is None) + str(isinstance(x, int)) + str(isinstance(x, dict)))
    try:
        out.append(str(x + 1))
    except TypeError as err:
        out.append("TypeError " + str(err))
    out.append(json.dumps([e, None, x]))
    return "|".join(out)
