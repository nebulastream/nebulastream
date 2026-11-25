# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a"], ["hello"]]
# dict(record, k=v) on a dict literal whose values have different types: replace a value (also with another type), add
# keys, keep the key order of Python's dict().
import json


def udf(s):
    row = {"word": s, "score": len(s) / 2, "index": len(s)}
    replaced = dict(row, score=int(row["score"]))
    added = dict(row, label="X", index=-1)
    plain = dict({"a": 1, "b": 2}, b=3)
    return json.dumps(replaced) + "|" + json.dumps(added) + "|" + str(plain) + "|" + str(list(added.keys()))
