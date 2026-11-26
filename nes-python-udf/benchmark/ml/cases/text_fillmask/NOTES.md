# text_fillmask

Model: `google-bert/bert-base-uncased`, `pipeline("fill-mask")` (model card "How to use"). The input is a sentence
with one `[MASK]`. The result is the 5 best tokens for the mask.

## Export and UDF design

- Input: float32 `[1, 128]` (input_ids and attention_mask, padded to 64).
- Output: float32 `[1, 64, 30522]`: the logits of all positions. **7.8 MB per row** (10.4 MB as base64).
  `inputs/post.jsonl` is about 146 MB for 14 rows. NES had problems with rows of about 10 MB in file sources.
- ONNX size: 532 MB. onnxruntime, 1 thread: about 0.5 s per call (64 tokens, shared machine).
- The pre UDFs take one argument, the text.
- The post UDFs take two arguments, `args=VARSIZED,BYTES`: the text and the logits. In SQL, this is
  `post(text, MODEL_INFERENCE(model, pre(text)))`. `inputs/post.jsonl` rows are `[text, {"b64": logits}]`. The e2e
  bench must pass the text through to the post.

### Why the post takes the text and the model gives all logits

- The post needs the mask position and all input ids, because the pipeline decodes the whole sequence with the token in
  place of the mask. The post gets the text and tokenizes it again. A query can give only the arguments of pre to
  the post, not values that pre computes. Thus the mask position cannot come from pre.
- The model gives the logits of all 64 positions. This is the honest version: the model is `BertForMaskedLM` without
  changes. An alternative export can find the mask position in the graph (`argmax(input_ids == 103)`, then a gather)
  and give only `[1, 30522]` (122 KB). That moves a step of the pipeline's postprocess into the model. The case does not
  use it.
- Length 64: the pipeline does not pad. The test sentences have at most 17 tokens (without [CLS] and [SEP]). A length of 128 gives 15.6 MB rows.

## What pre and post do

- Pre (verbatim): the pipeline's `preprocess()`: the tokenizer call and the check for a mask token (from
  `ensure_exactly_one_mask_token`).
- Pre (port): `lib/bert_wordpiece.py`. `[MASK]` is a special token. The tokenizer splits the text at `[MASK]` before the
  basic tokenizer runs, so the port does `text.split("[MASK]")`. Without this, the basic tokenizer makes `[`, `mask`,
  `]` from it.
- Post (verbatim): the pipeline object and its own `postprocess()`. The wrapper builds `model_outputs` from the
  tokenized text and the logits of MODEL_INFERENCE (as `text_ner`). The pipeline loads the weights of the model. The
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

- ONNX vs torch: max abs diff 1.2e-04 on the logits of the real tokens (the logits are about -10 to 20).
- Pipeline vs pre + ONNX + verbatim post: 14 of 14 agree (same tokens, token_str and sequence, score rtol 1e-4).
- Port vs verbatim: pre is the same on 14 of 14 (bit-exact). Post is the same on 14 of 14 with score rtol 1e-4.
  torch's float32 softmax is off by up to 2e-5 relative (a fast exp). numpy's float32 softmax is within 1e-7 of
  float64. Thus the compare tolerance of the post files is rtol 1e-4.
- The inputs include the model card example, apostrophes (`can't`, `it's`, `we'll`), `U.S.`, an emoji (`[UNK]`),
  accents, a Chinese word, the mask at the start, tabs and extra spaces, and a `##` prediction (`whitehouse`).

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:15) |
| verbatim_post | reject | `no module named 'transformers'` (verbatim_post.py:20) |
| port_pre | ok | |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines. The codon_diff run of the post
files takes about 2 minutes because of the 7.8 MB inputs.

Size: port_pre 23 code lines, port_post 58 code lines. Lines changed in copied library code: 0.
