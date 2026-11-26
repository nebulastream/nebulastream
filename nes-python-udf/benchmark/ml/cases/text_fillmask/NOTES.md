# text_fillmask

Model: `google-bert/bert-base-uncased`, `pipeline("fill-mask")` (model card "How to use"). The input is a sentence
with one `[MASK]`. The result is the 5 best tokens for the mask.

## Export and UDF design

- `model.onnx` is a stock export, as optimum or the transformers ONNX guide make it: the HF model `BertForMaskedLM`
  itself, with its own input and output names and dynamic batch and sequence axes.
- Inputs: `input_ids`, `attention_mask`, `token_type_ids`, int64 `[batch, sequence]` (optimum's order).
- Output: `logits`, float32 `[batch, sequence, 30522]`: the logits of all positions. For one row: `[1, L, 30522]`, L
  unpadded tokens, 122 kB per token.
- Removed wrapper: before, the model took one float32 tensor `[1, 128]` (ids and mask, padded to 64) and cast it to
  int64. Nothing of it is left.
- **Row size: 1.1 to 2.3 MB of logits per row, mean 1.5 MB** (9 to 19 tokens). Before: 7.8 MB for every row (64
  padded positions). `inputs/post.jsonl` is 27 MB for 14 rows (before: about 146 MB).
- ONNX size: 532 MB. onnxruntime, 1 thread: about 86 ms per call for 9 tokens, 135 ms for 19 tokens (shared machine).
  Before: about 0.5 s per call (64 tokens).
- Pre UDFs: `pre(text)` gives the token ids as int64 bytes, not padded, truncated to the model's 512 positions (before:
  64). `mask(input_ids)` gives one int64 1 per id. `token_types(input_ids)` gives one int64 0 per id.
- The post UDFs take two arguments, `args=BYTES,BYTES`: the `input_ids` field (MODEL_INFERENCE passes the model input
  fields through) and the logits. `inputs/post.jsonl` rows are `[{"b64": input_ids}, {"b64": logits}]`.
- `model.json`: the three inputs from `pre($0)`, `mask(input_ids)`, `token_types(input_ids)`, output `logits`,
  `post(input_ids, logits)`.

### Why the post takes input_ids and the model gives all logits

- The post needs the mask position and all input ids, because the pipeline decodes the whole sequence with the token in
  place of the mask. Before, the post got the text and tokenized it again. Now the post gets the `input_ids` field
  itself. The verbatim post gives it to the pipeline's `postprocess()` as `model_outputs["input_ids"]`, as `_forward`
  does. The port post maps the ids to tokens with the vocabulary. The tokenizer is not in the post any more.
- The model gives the logits of all positions. This is the honest version: the model is `BertForMaskedLM` without
  changes. An alternative export can find the mask position in the graph (`argmax(input_ids == 103)`, then a gather)
  and give only `[1, 30522]` (122 kB). That moves a step of the pipeline's postprocess into the model. The case does not
  use it.
- The pipeline does not truncate. The UDFs truncate at 512 (`truncation=True`), because the model has 512 positions.
  The test sentences have at most 19 tokens.

## What pre and post do

- Pre (verbatim): the pipeline's `preprocess()`: the tokenizer call and the check for a mask token (from
  `ensure_exactly_one_mask_token`).
- Pre (port): `lib/bert_wordpiece.py`. `[MASK]` is a special token. The tokenizer splits the text at `[MASK]` before the
  basic tokenizer runs, so the port does `text.split("[MASK]")`. Without this, the basic tokenizer makes `[`, `mask`,
  `]` from it.
- Post (verbatim): the pipeline object and its own `postprocess()`. The wrapper builds `model_outputs` from the
  `input_ids` field and the logits of MODEL_INFERENCE. The pipeline loads the weights of the model. The
  post does not use them.
- Post (port): softmax at the mask position, `argsort` for the 5 best tokens, and the pipeline dict `score`, `token`,
  `token_str`, `sequence`. The decoding is the WordPiece decoder of the tokenizers library (tokenizer.json:
  `cleanup: true`):
  - A `##` piece joins the previous token. Other tokens get a space before them.
  - The cleanup replacements (`" ."` to `"."`, ...) run on each token, not on the full string. Thus only `" ."`,
    `" ?"`, `" !"`, `" ,"` have an effect. `"u. s."` stays with the space.
  - `token_str` is the token alone. A `##house` token keeps its `##`.
  - The sequence skips all special tokens. `[UNK]` is a special token, so an emoji disappears from the sequence.
  - `clean_up_tokenization_spaces` is `False` for this tokenizer, so transformers adds no other cleanup.

## Agreement (CPython)

- ONNX vs torch: max abs diff 9.4e-05 (stock export, all positions are real tokens; the logits are about -10 to 20).
- Pipeline vs pre + ONNX + verbatim post: 14 of 14 agree (same tokens, token_str and sequence, score rtol 1e-4).
- Port vs verbatim: pre is the same on 14 of 14 (bit-exact). Post is the same on 14 of 14 with score rtol 1e-4.
  torch's float32 softmax is off by up to 2e-5 relative (a fast exp). numpy's float32 softmax is within 1e-7 of
  float64. Thus the compare tolerance of the post files is rtol 1e-4.
- The inputs include the model card example, apostrophes (`can't`, `it's`, `we'll`), `U.S.`, an emoji (`[UNK]`),
  accents, a Chinese word, the mask at the start, tabs and extra spaces, and a `##` prediction (`whitehouse`).

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:16) |
| verbatim_post | reject | `no module named 'transformers'` (verbatim_post.py:18) |
| port_pre | ok | |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines. The codon_diff run of port_post
takes about 30 s (before: about 2 minutes with the 7.8 MB inputs). In the pre files, codon_diff runs only the entry `pre`.

Size: port_pre 27 code lines, port_post 45 code lines. Lines changed in copied library code: 0.
