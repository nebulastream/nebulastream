# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a b"], ["Ġ t"], ["x y z"]]
# tuple(list) as a dict key and a set element (GPT-2's bpe_ranks: dict(zip([tuple(s.split()) ...], range(n)))).
MERGES = "a b\nĠ t\nab c"
RANKS = dict(zip([tuple(m.split()) for m in MERGES.split("\n")], range(3)))


def f(text):
    key = tuple(text.split())
    word = tuple("abc")
    pairs = set()
    pairs.add((word[0], word[1]))
    pair = (word[0], word[1])
    return f"{RANKS.get(pair, -1)} {pair in RANKS} {RANKS.get(('a', 'b'), 9)} {RANKS.get(key, -1)} {len(key)} {key in RANKS} {word[1:]} {word.index('b', 1)} {len(pairs)}"
