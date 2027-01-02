import json


def f(text):
    d = json.loads(text)
    return d["user"] + ":" + str(d["count"] + 1) + ":" + str(d.get("missing") is None)
