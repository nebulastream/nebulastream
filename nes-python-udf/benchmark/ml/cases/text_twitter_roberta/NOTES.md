# text_twitter_roberta

Model: `cardiffnlp/twitter-roberta-base-sentiment-latest` (3 labels: negative, neutral, positive). RoBERTa byte-level BPE.

## Export

- Input: float32 `[1, 256]` (input_ids and attention_mask, padded to 128 with `<pad>` = 1).
- Output: float32 `[1, 3]` (logits).
- `ovc` accepts the model: Parameter `x` [1, 256], Result [1, 3].
- The model card calls the tokenizer without truncation. The wrapper truncates to 128 tokens.

## Tokenizer library

- transformers 5.24.1 has no slow GPT-2 or RoBERTa tokenizer. Only `tokenization_bert_legacy.py` exists, and CLVP has a
  modified copy of the BPE.
- `lib/gpt2_bpe.py` is OpenAI's `gpt-2/src/encoder.py`, copied verbatim (last change e5c5054, 2019) with its Modified
  MIT license. RoBERTa uses this BPE unchanged.
- The port builds the `Encoder` as `get_encoder()` does. The generated modules are `vocab_twitter_roberta.py` (vocab.json)
  and `merges_twitter_roberta.py` (merges.txt without the version line).
- `encoder.py` uses `import regex as re` for `\p{L}` and `\p{N}`. CPython's `re` rejects `\p{L}`. The `regex` package
  is in `env.sh` (a dependency of transformers).

## Agreement (CPython)

- The reference is `pipeline("sentiment-analysis", top_k=None)` on the `preprocess()`ed text, with the tokenizer limited
  to 128 tokens.
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (same ranking, score within 1e-4).
- Port vs verbatim: pre is the same on 13 of 13 (bit-exact). Post is the same on 13 of 13.
- The post result is the pipeline's format `[{"label", "score"}, ...]`, best first. The model card prints this ranking.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:13) |
| verbatim_post | reject | `no module named 'scipy.special'` (verbatim_post.py:13) |
| port_pre | reject | `no module named 'regex'` (lib/gpt2_bpe.py:35) |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 22 code lines, port_post 10 code lines, lib/gpt2_bpe.py 90 code lines. Lines changed in copied library
code: 0. No `# NES:` changes in the port.

## Codon gaps

- No `regex` module (lib/gpt2_bpe.py:35).

Codon's own `re` supports `\p{L}`, `\p{N}` and `(?!\S)`. A probe gives the GPT-2 split in Codon. CPython's `re`
raises an error on the same pattern. Thus `import re` works only in Codon, and no single source works in both.
`try: import regex as re` / `except ImportError: import re` does not help: Codon then reports `name 're' is not defined`.

Behind the first gap (exploration on copies in /tmp, compared with the CPython port): with these changes, Codon gives
the same tensors as CPython on 13 of 13 rows:

- `import re` instead of `regex` (lib/gpt2_bpe.py:35).
- `tuple(merge_str.split())` (a tuple of unknown length) as a dict key (port_pre.py:22). Codon makes
  `Tuple[int, Array[str]]`, which has no `__hash__`. Fix: `(s.split()[0], s.split()[1])`.
- `self.cache = {}`, an empty dict that only a later method fills (lib/gpt2_bpe.py:80). It becomes
  `Dict[NoneType, NoneType]`. Fix: `dict[str, str]()`.
- `word = tuple(token)`, a tuple of the characters of a str (lib/gpt2_bpe.py:88). `get_pairs` then fails
  (`'Ptr[byte]' object has no attribute '__hash__'`). Fix: `list(token)`, and `list(new_word)` at line 116.
- `self.bpe_ranks.get(pair, float('inf'))` on a `dict[..., int]` (lib/gpt2_bpe.py:95). Fix: an int sentinel `1 << 62`.
- `list.index(x, start)` (lib/gpt2_bpe.py:103). Codon takes only one argument. Fix: `word[i:].index(first) + i`.
- `self.cache[token] = word` (lib/gpt2_bpe.py:123) compiles, but the runner crashes with SIGSEGV. A probe (a class with
  a `dict[str, str]` cache in a module-level instance) gives wrong strings: a str cached in row 0 is garbage in row 2.
  Strings that one row makes and module-level state keeps are not valid in later rows. Fix: no cache store.
- `@lru_cache()` on `bytes_to_unicode` works.
