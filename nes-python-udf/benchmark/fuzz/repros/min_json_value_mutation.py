# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["{\"a\": [3, 1, 2], \"tel\": 5, \"name\": \"Jürgen\", \"drop\": null}"], ["{\"a\": [], \"tel\": 1.5, \"name\": \"X\", \"drop\": {\"k\": true}}"]]
import json


def udf(s):
    obj = json.loads(s)
    arr = obj["a"]
    parts = [json.dumps(arr[::-1]), json.dumps(arr[1:])]
    if len(arr) > 0:
        parts.append(str(arr.pop()))
    arr.extend(json.loads("[7, \"x\"]"))
    arr.append("y")
    arr.insert(0, None)
    obj["tel"] += 1
    obj["new"] = [1.0, 2.5]
    obj["map"] = {"z": "w"}
    parts.append(str(obj.pop("drop", None)))
    parts.append(str(obj.pop("missing", None)))
    parts.append(obj["name"].casefold())
    parts.append(json.dumps(obj))
    parts.append(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))
    parts.append(json.dumps(obj, sort_keys=True))
    return " | ".join(parts)
