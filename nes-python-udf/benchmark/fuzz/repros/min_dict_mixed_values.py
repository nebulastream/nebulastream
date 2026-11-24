# codon-fuzz: entry=udf args=VARSIZED,INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["$1,200", 3], ["$75", 0], ["sold", -2]]
import json


def price_of(row):
    p = 0
    if row["offer"] == "sold":
        p = 10 * row["sqft"]
    else:
        p = int(row["price"][1:].replace(",", "")) + row["sqft"]
    return p


def flags(row):
    return [str("sqft" in row), str("nope" in row), str(row.get("sqft", -1)), str(len(row)), ",".join(row.keys())]


def udf(price, sqft):
    offer = "sold" if price == "sold" else "list"
    row = {"price": price, "offer": offer, "sqft": sqft, "facts and features": 2.5}
    parts = [str(price_of(row))]
    parts += flags(row)
    row["sqft"] = sqft * 2
    parts.append(str(row["sqft"]))
    parts.append(" ".join(k for k in row))
    parts.append(str(row))
    parts.append(json.dumps(row))
    pairs = []
    for k, v in row.items():
        pairs.append(k + "=" + str(v))
    parts.append(";".join(pairs))
    count = 0
    for v in row.values():
        count += 1
    parts.append(str(count))
    same = {"a": price, "b": offer}
    same["c"] = "new"
    parts.append(str(len(same)))
    try:
        row["missing"]
    except KeyError as error:
        parts.append("KeyError " + str(error))
    return " | ".join(parts)
