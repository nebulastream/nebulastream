# text_ner

Model: `dslim/bert-base-NER` (token classification, 9 B-/I- labels over PER, ORG, LOC and MISC). Cased WordPiece.

## Export and UDF design

- Input: float32 `[1, 256]` (input_ids and attention_mask, padded to 128).
- Output: float32 `[1, 128, 9]` (logits per token).
- `ovc` accepts the model: Parameter `x` [1, 256], Result [1, 128, 9].
- The post UDFs take two arguments, `args=VARSIZED,BYTES`: the original text and the logits. In SQL, this is
  `post(text, MODEL_INFERENCE(model, pre(text)))`. `inputs/post.jsonl` rows are `[text, {"b64": logits}]`.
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

- The reference is `pipeline("ner", aggregation_strategy="simple")` with a tokenizer limited to 128 tokens (the default is 512).
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (same entities, words and offsets, score within 1e-4).
- Port vs verbatim: pre is the same on 13 of 13 (bit-exact). Post is the same on 13 of 13 (score rtol 1e-5).
- The inputs include accents, emoji (gives `[UNK]`), CJK, U.S.A.-style punctuation, lower-case names, whitespace, a
  zero-width space, the empty string, and a long text that is truncated at 128 tokens.
- Limit of the port offsets: an input that NFC normalisation changes (decomposed accents) is not handled. No such
  input is in the case.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:12) |
| verbatim_post | reject | `no module named 'torch'` (verbatim_post.py:15) |
| port_pre | ok (E125) | |
| port_post | reject (E125) | `Python UDF requires unsupported external functions cnp_exp_float32` (port_post.py:161) |

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 16 code lines, port_post 116 code lines (about 45 of them copied from the pipeline). Lines changed in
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
