# text_ner

Model: `dslim/bert-base-NER` (token classification, 9 B-/I- labels over PER, ORG, LOC and MISC). Cased WordPiece.

## Export and UDF design

- `model.onnx` is a stock export, as optimum or the transformers ONNX guide make it: the HF model itself, with its own
  input and output names and dynamic batch and sequence axes.
- Inputs: `input_ids`, `attention_mask`, `token_type_ids`, int64 `[batch, sequence]` (optimum's order).
- Output: `logits`, float32 `[batch, sequence, 9]`. For one row: `[1, L, 9]`, L unpadded tokens.
- Removed wrapper: before, the model took one float32 tensor `[1, 256]` (ids and mask, padded to 128) and cast it to
  int64. Nothing of it is left.
- ONNX size: 431 MB. onnxruntime, 1 thread: about 58 ms per call for 11 tokens, 400 ms for 122 tokens (shared machine).
- Pre UDFs: `pre(text)` gives the token ids as int64 bytes, not padded, truncated to the model's 512 positions (before:
  128). `mask(input_ids)` gives one int64 1 per id. `token_types(input_ids)` gives one int64 0 per id.
- The post UDFs take two arguments, `args=VARSIZED,BYTES`: the original text and the logits. `inputs/post.jsonl` rows
  are `[text, {"b64": logits}]`. The post gets L from the size of the logits.
- `model.json`: the three inputs from `pre($0)`, `mask(input_ids)`, `token_types(input_ids)`, output `logits`,
  `post($0, logits)`. The e2e bench must give the text to the post.
- Grouping is the pipeline's `aggregation_strategy="simple"`. The post UDF needs the tokens and their character offsets.
  It tokenizes the text again.
  - Verbatim post: the fast tokenizer gives offsets and the special-token mask. The pipeline's own `postprocess()` gets
    them together with the logits.
  - Port post: the slow tokenizer (`lib/bert_wordpiece.py`, `do_lower_case=False`) tokenizes. `tokenize_with_offsets()`
    finds each token in the text and skips the characters that the tokenizer drops. `aggregate()`, `group_entities()`,
    `group_sub_entities()` and `get_tag()` are copied from transformers' `token_classification.py`.
    `convert_tokens_to_string()` copies the fast WordPiece decoder: `##` joins, and a cleanup runs on each token.
- The vocabulary module is `generated/vocab_dslim_bert_base_ner.py`.

## Agreement (CPython)

- The reference is `pipeline("ner", aggregation_strategy="simple")`. It truncates at the tokenizer's 512 tokens, as the UDFs.
- ONNX vs torch: max abs diff of the logits 6.7e-6.
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (same entities, words and offsets, score within 1e-4).
- Port vs verbatim: pre is the same on 13 of 13 (bit-exact). Post is the same on 13 of 13 (score rtol 1e-5).
- The inputs include accents, emoji (gives `[UNK]`), CJK, U.S.A.-style punctuation, lower-case names, whitespace, a
  zero-width space, the empty string, and a long text (122 tokens). No input has more than 510 word pieces, so the
  truncation is not tested.
- Limit of the port offsets: an input that NFC normalisation changes (decomposed accents) is not handled. No such
  input is in the case.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:14) |
| verbatim_post | reject | `no module named 'transformers'` (verbatim_post.py:17) |
| port_pre | ok (E125) | |
| port_post | ok (E127) | E125: reject, `cnp_exp_float32` (port_post.py:161), now in the plugin `numpy` |

Codon reports line numbers one higher than the file. The table gives the file lines.

Stock export run: all four statuses as above. In the pre files, codon_diff runs only the entry `pre`. A separate codon_diff check of
`mask` and `token_types` with BYTES arguments gave the same bytes as CPython on 13 of 13 rows.

Size: port_pre 20 code lines, port_post 116 code lines (about 45 of them copied from the pipeline). Lines changed in
copied library code: 0. No `# NES:` changes in the port.

## Codon gaps

- A `None` default parameter that the function rebinds to a list (lib/bert_wordpiece.py:103). Fixed in E125 (Codon fork branch nes-none-default): the None-default rewrite, narrowing after `if x is None: break`,
membership in a `Set[NoneType]`, and `x is not False` for a value that is always `None`.
- `dict(entity, score=float(...))` on a record (port_post.py:180). Fixed in E125: `dict(record, k=v)` is a dict
  literal with the record's keys.
- `np.exp` on an array variable (port_post.py:161): `cnp_exp_float32` is not in the UDF ABI (NES runtime). Open.

Behind the first gap (exploration on copies in /tmp, not in the repository):

- port_pre needs the same 4 changes as text_minilm (lib/bert_wordpiece.py:105, 120, 267/276, and
  `BasicTokenizer(do_lower_case=False, strip_accents=False)` for line 139). Then Codon gives the same tensors on
  13 of 13 rows.
- port_post needs these changes. Then Codon gives the same result on 13 of 13 rows (status ok):
  - `dict(entity, score=float(...))` on a dict literal with mixed value types (port_post.py:180). The Codon fork
    makes such a literal a record (`_NesRecord`), and `dict(record, **kwargs)` does not exist. Fix: `float()` in
    `group_sub_entities` (line 95) and `json.dumps(result)`.
  - `np.exp(logits - maxes)` on the `[128, 9]` array with a `keepdims` max (port_post.py:161). The result is
    `Python UDF requires unsupported external functions cnp_exp_float32`, also with float64. A probe shows the same
    for `np.exp(x)` on a plain 1-D array of 1152 values. `np.exp(x - x.max())` on a 1-D array compiles (it is in
    text_twitter_roberta). Fix: a softmax for each token row (1-D).
