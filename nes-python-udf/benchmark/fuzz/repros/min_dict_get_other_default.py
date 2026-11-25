# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["ab"], ["zz"], ["bc"], ["cd"]]
# dict.get with a default of another type than the values: GPT-2's
# `min(pairs, key=lambda pair: self.bpe_ranks.get(pair, float('inf')))` on an int dict.
RANKS = {"ab": 3, "bc": 1, "cd": 7}


def f(text):
    r = RANKS.get(text, float("inf"))
    best = min(["ab", "zz", "bc", "cd"], key=lambda k: RANKS.get(k, float("inf")))
    worst = max(["ab", "cd", "zz"], key=lambda k: RANKS.get(k, -1.5))
    s = RANKS.get("zz", 2.5)
    ranked = sorted(["cd", "zz", "ab", "bc"], key=lambda k: RANKS.get(k, 2.5))
    return f"{r} {best} {worst} {r < 5} {r == 3} {r < s} {s < r} {r >= s} {r == s} {r != s} {ranked}"
