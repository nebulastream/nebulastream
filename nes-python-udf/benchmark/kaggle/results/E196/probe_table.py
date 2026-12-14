"""E196: per compile, the functions Codon emitted for the cell, split into new and already defined by the base."""
import json, sys, collections
path = sys.argv[1] if len(sys.argv) > 1 else "probe.jsonl"
for index, line in enumerate(open(path), 1):
    record = json.loads(line)
    funcs = record["functions"]
    groups = collections.defaultdict(lambda: [0, 0, 0])
    for name, in_base, private, instructions, kept in funcs:
        key = ("base" if in_base else "new") + ("/private" if private else "/external")
        groups[key][0] += 1
        groups[key][1] += instructions
        groups[key][2] += kept
    print(f"{index} {record['symbol'][:40]:40} " + "  ".join(f"{k}: {v[0]} fn {v[1]} instr {v[2]} kept" for k, v in sorted(groups.items())))
