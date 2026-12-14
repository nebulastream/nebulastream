"""E190: per UDF and phase group, median of 10 runs, direction against the UDF before (ranges overlap: '='), debug info on and off."""
import json, statistics as st
s = json.load(open("summary.json"))
GROUPS = ["stdlib load", "parse + type check", "Codon IR passes", "LLVM IR", "link base", "link other + remove unused", "LLVM O1",
          "restore", "extend base", "bitcode + cleanup", "total"]
for g in GROUPS:
    row = []
    for i in range(1, 8):
        on = s[f"on {i}"][g]; off = s[f"off {i}"][g]
        d = ""
        if i > 1:
            prev = s[f"on {i-1}"][g]
            d = "=" if not (min(on) > max(prev) or max(on) < min(prev)) else ("↑" if st.median(on) > st.median(prev) else "↓")
        row.append(f"{st.median(on):6.0f}{d:1}[{min(on):.0f}-{max(on):.0f}]/{st.median(off):.0f}")
    print(g[:22].ljust(22), "  ".join(row))
