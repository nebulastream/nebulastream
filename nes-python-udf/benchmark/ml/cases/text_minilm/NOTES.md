# text_minilm

Model: `sentence-transformers/all-MiniLM-L6-v2` (sentence embeddings, 384 values).

## Export

- `prepare.py` needs sentence-transformers, which is not in `env.sh`:
  `${ML_PYTHON% python} --with sentence-transformers==6.3.0 python prepare.py`.
- Input: float32 `[1, 256]` (input_ids and attention_mask, padded to 128).
- Output: float32 `[1, 128, 385]`. The model appends the attention mask to the 384 token-embedding values of each token.
  The post UDF thus gets the mask and keeps the model card's `mean_pooling` code unchanged. The pooling is not in the
  model.
- One row of `inputs/post.jsonl` is 197 kB (3.4 MB for 13 rows).
- `ovc` accepts the model: Parameter `x` [1, 256], Result [1, 128, 385].
- The vocabulary is the bert-base-uncased vocabulary of text_sst2. `prepare.py` checks this and uses
  `generated/vocab_bert_base_uncased.py`.

## Agreement (CPython)

- The official pipeline is `SentenceTransformer.encode` with `max_seq_length = 128` (the default is 256, the UDFs use 128).
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (rtol 1e-4, atol 1e-5). The minimum cosine is 1.0000000.
- Port vs verbatim: pre is the same on 13 of 13 (bit-exact). Post agrees on 13 of 13 (rtol 1e-5, atol 1e-6).

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:12) |
| verbatim_post | reject | `no module named 'torch'` (verbatim_post.py:13) |
| port_pre | ok (E125) | |
| port_post | ok | after one `# NES:` change, see below |

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 16 code lines, port_post 12 code lines. Lines changed in copied library code: 0.

Change for Codon in the port (`# NES:`): port_post.py:28. `json.dumps(x.tolist())` became
`json.dumps([float(v) for v in x])`. Before the change, all 13 rows gave
`ERROR Object of type float32 is not JSON serializable`.

## Codon gaps

- `ndarray.tolist()` of a float32 array keeps float32 items, and `json.dumps` rejects them (port_post.py:28, before the change).
- A `None` default parameter that the function rebinds to a list (`if never_split is None: never_split = []`)
  (lib/bert_wordpiece.py:103). Fixed in E125 (Codon fork branch nes-none-default): the None-default rewrite, narrowing after `if x is None: break`,
membership in a `Set[NoneType]`, and `x is not False` for a value that is always `None`. The 4 changes below are no longer necessary.

Behind the first port_pre gap (exploration on a copy in /tmp, not in the repository), port_pre needs 4 more changes.
With them, Codon gives the same tensors as CPython on 13 of 13 rows:

- `set(never_split)` and `never_split.union(set(never_split))` with a `None`-typed parameter (lib/bert_wordpiece.py:105, 120).
  Fix: `self.never_split = set[str]()` and `never_split = self.never_split`.
- `self.strip_accents is not False` when `strip_accents` is `None` (lib/bert_wordpiece.py:139). Fix at the call site:
  `BasicTokenizer(do_lower_case=True, strip_accents=True)`. For the uncased tokenizer, this does the same as `None`.
- `cur_substr = None`, then a `str` (lib/bert_wordpiece.py:267). The list becomes `List[Optional[str]]` and
  `output_tokens.extend(sub_tokens)` fails (line 285). Fix: `cur_substr = ""` and `if not cur_substr:`.
