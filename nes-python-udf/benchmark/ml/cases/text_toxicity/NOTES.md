# text_toxicity

Model: `unitary/toxic-bert` (Jigsaw toxic comment classification, multi-label). Uncased WordPiece, the vocabulary of
bert-base-uncased. Six labels: toxic, severe_toxic, obscene, threat, insult, identity_hate.

## Source of the verbatim level

The model card shows only the detoxify library. Its `original` model loads a checkpoint from GitHub, not this Hub
model, and the card says that the two give different results. Thus the verbatim level is the transformers
text-classification pipeline: `pipeline("text-classification", model="unitary/toxic-bert", top_k=None)` and
`function_to_apply="sigmoid"`. config.json has `problem_type: multi_label_classification`, so the pipeline also uses a
sigmoid by default.

## Export and UDF design

- `model.onnx` is a stock export, as optimum or the transformers ONNX guide make it: the HF model itself, with its own
  input and output names and dynamic batch and sequence axes.
- Inputs: `input_ids`, `attention_mask`, `token_type_ids`, int64 `[batch, sequence]` (optimum's order).
- Output: `logits`, float32 `[batch, 6]`.
- Removed wrapper: before, the model took one float32 tensor `[1, 256]` (ids and mask, padded to 128) and cast it to
  int64. Nothing of it is left.
- ONNX size: 438 MB. onnxruntime, 1 thread: about 51 ms per call for 8 tokens, 68 ms for 17 tokens (shared machine).
  Before, every call ran on 128 tokens (about 0.44 s).
- Pre UDFs: `pre(text)` gives the token ids as int64 bytes, not padded. `mask(input_ids)` gives one int64 1 per id.
  `token_types(input_ids)` gives one int64 0 per id.
- The pipeline does not truncate by default. The UDFs (and the reference pipeline call, `truncation=True`) truncate to
  the model's 512 positions. All test texts are shorter (at most 17 tokens).
- The post UDFs take only the logits, `args=BYTES`. They did not change.
- `model.json`: the three inputs from `pre($0)`, `mask(input_ids)`, `token_types(input_ids)`, output `logits`,
  `post(logits)`.

## What pre and post do

- Pre: the tokenizer call of the pipeline's `preprocess()`. The port uses `lib/bert_wordpiece.py` with lower case.
  tokenizer_config.json does not set `do_lower_case`, and `BertTokenizer` uses lower case by default.
- Post (verbatim): the pipeline object and its own `postprocess()` with the parameters that `top_k=None,
  function_to_apply="sigmoid"` set (`_sanitize_parameters`, marked `# Wrapper`).
- Post (port): `1 / (1 + exp(-logits))` (the pipeline's `sigmoid`), all six labels with their scores, sorted from the
  highest score.

## Agreement (CPython)

- ONNX vs torch: max abs diff 2.9e-06 (stock export).
- Pipeline vs pre + ONNX + verbatim post: 12 of 12 agree (same label order, score rtol 1e-4).
- Port vs verbatim: pre is the same on 12 of 12 (bit-exact). Post is the same on 12 of 12 (rtol 1e-5).
- The inputs are mild: 6 friendly or neutral texts (one in German, one with an emoji and accents) and 6 rude texts.
  The `toxic` score goes from 0.001 to 0.99. One threat-like text gets 0.37.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:15) |
| verbatim_post | reject | `no module named 'transformers'` (verbatim_post.py:16) |
| port_pre | ok | |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines.

In the pre files, codon_diff runs only the entry `pre`. `mask` and `token_types` are the same code as in text_ner, where a codon_diff
check with BYTES arguments gave the same bytes as CPython.

Size: port_pre 20 code lines, port_post 9 code lines. Lines changed in copied library code: 0.
