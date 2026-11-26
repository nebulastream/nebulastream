# text_twitter_roberta

Model: `cardiffnlp/twitter-roberta-base-sentiment-latest` (3 labels: negative, neutral, positive). RoBERTa byte-level BPE.

## Export

- Stock export (`torch.onnx.export` of the HF model as optimum or the transformers ONNX guide do it, no wrapper):
  - Inputs: `input_ids` and `attention_mask`, int64 `[batch, sequence]`, both dimensions dynamic.
  - Output: `logits`, float32 `[batch, 3]`.
- NES: one VARSIZED field per tensor (`CREATE MODEL ... INPUT (input_ids VARSIZED, attention_mask VARSIZED) OUTPUT
  (logits VARSIZED)`). The batch is 1. The size of the field sets the sequence length of each inference.
- Removed wrapper: `SingleTensor` (one float32 input `[1, 256]`, input_ids and attention_mask padded to 128 and cast
  back to int64 in the model).
- The token ids are not padded. They are truncated to 512 tokens (the model has 514 positions; RoBERTa uses 2 as an
  offset). The model card calls the tokenizer without truncation. Before, the wrapper truncated to 128 tokens.
- `model.onnx` is 499 MB. ONNX against torch: max abs diff of the logits 3.1e-6 (sequence lengths 2 to 202).
- onnxruntime with 1 thread: about 55 ms per call for 10 tokens (shared machine).

## UDFs and model.json

- `pre(text)`: the input_ids as int64 bytes, without padding. `mask(input_ids)`: the attention_mask (one 1 per id), in
  the same files (port_pre.py, verbatim_pre.py).
- `post(logits)`: unchanged. No pass-through fields.
- `model.json`: `input_ids` from `pre($0)`, `attention_mask` from `mask(input_ids)`, output `logits`, `post(logits)`.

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
  to 512 tokens.
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (same ranking, score within 1e-4).
- Port vs verbatim: pre and mask are the same on 13 of 13 (bit-exact). Post is the same on 13 of 13.
- The post result is the pipeline's format `[{"label", "score"}, ...]`, best first. The model card prints this ranking.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:13) |
| verbatim_post | ok | (Codon's scipy.special shim) |
| port_pre | ok (E128) | |
| port_post | ok | |

The extra pre functions (`mask`) are not codon_diff entries. A copy of port_pre.py with each as the entry (args=BYTES, the port input_ids of inputs/pre.jsonl as rows) is ok in Codon on all rows (13 rows).

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 22 code lines, port_post 10 code lines, lib/gpt2_bpe.py 90 code lines. Lines changed in copied library
code: 1 (E128: the type annotation of `self.cache`, lib/gpt2_bpe.py:80).

## Codon gaps

E128 (Codon fork 508544f, NES `regex` module): port_pre is ok, the same tensors as CPython on 13 of 13 rows. Status of
the gaps that the exploration below found (on E121):

- `regex`: a module of the NES `re` plugin (`codon-plugins/re/codon/regex.codon`) that gives the API of `re`. RE2 and
  PCRE2 accept `\p{L}`, `\p{N}` and `(?!\S)`. Fixed.
- `tuple(merge_str.split())` and `tuple(token)`: in Python files, `tuple(iterable)` is a tuple of the items with a length
  known at run time (`DynamicTuple`). A pair `(a, b)` converts to it as a dict key. Fixed.
- `self.bpe_ranks.get(pair, float('inf'))` on an int dict: the result is `Union[int, float]`, and Union comparisons
  dispatch on both sides. Fixed.
- `word.index(first, i)` on a tuple: `index(x, start, stop)` and `count(x)` on `DynamicTuple`. Fixed.
- `self.cache = {}` filled only by `bpe()`: open in Codon. Codon types the fields of a class when the object is built.
  The port has the change `self.cache: dict[str, str] = {}` (marked `NES:`).
- `self.cache[token] = word` in a module-level object: copy-on-write module state (the decision to reset writes to
  globals per call) makes the store safe. The cache is empty at the start of each row.

### Exploration on E121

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
