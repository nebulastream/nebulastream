# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["Hello world!  I'm 42 años  "], ["naïve café 3.14\t\nx"], ["日本語 テキスト!!"], [""], ["   "], ["don't you've 9 Ⅻ ²"]]
# The third-party module `regex` (needs the package in the reference: run with --reference-python "$ML_PYTHON"):
# GPT-2's pre-tokenizer pattern with Unicode properties and a lookahead, and \P{...}.
import regex as re

PAT = re.compile(r"""'s|'t|'re|'ve|'m|'ll|'d| ?\p{L}+| ?\p{N}+| ?[^\s\p{L}\p{N}]+|\s+(?!\S)|\s+""")


def f(text):
    tokens = re.findall(PAT, text)
    letters = re.sub(r"\P{L}+", "_", text)
    return "|".join(tokens) + " / " + letters
