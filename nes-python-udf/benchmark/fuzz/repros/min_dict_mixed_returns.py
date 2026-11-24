# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["GET /a 200"], ["POST /b/c 404"], ["broken"], [""]]
import json
import re


def parse(line):
    match = re.search(r"^(\S+) (\S+) (\d{3})$", line)
    if match:
        return {"method": match[1], "path": match[2], "status": int(match[3])}
    else:
        return {"method": "", "path": "", "status": -1}


def summary(line):
    row = parse(line)
    return {"ok": row["status"] == 200, "status": row["status"], "method": row["method"]}


def udf(line):
    row = parse(line)
    return json.dumps(row, sort_keys=True) + " | " + json.dumps(summary(line)) + " | " + str(row["path"])
