# text_rerank

Model: `cross-encoder/ms-marco-MiniLM-L6-v2` (retrieval reranking, MS MARCO). A cross-encoder gives one relevance score
for a (query, passage) pair. Uncased WordPiece, the vocabulary of bert-base-uncased.

## Export and UDF design

- Stock export (`torch.onnx.export` of the HF model as optimum or the transformers ONNX guide do it, no wrapper):
  - Inputs: `input_ids`, `attention_mask` and `token_type_ids` of `[CLS] query [SEP] passage [SEP]`, int64
    `[batch, sequence]`, both dimensions dynamic. BERT needs the token types for a pair (0 for the query part, 1 for the
    passage part).
  - Output: `logits`, float32 `[batch, 1]`.
- NES: one VARSIZED field per tensor. The batch is 1. The size of the field sets the sequence length of each inference.
- Removed wrapper: `SingleTensor` (one float32 input `[1, 1536]`, the three tensors padded to 512 and cast back to int64).
- ONNX size: 91 MB. ONNX against torch: max abs diff 3.8e-6 (sequence lengths 18 to 512). onnxruntime, 1 thread: about
  17 ms per call for 34 tokens (before: about 0.33 s for 512 padded tokens; shared machine).
- The pre UDFs take two arguments, `args=VARSIZED,VARSIZED`: the query and the passage. `pre` gives the input_ids as int64
  bytes without padding. `mask(input_ids)` gives the attention_mask (one 1 per id). `token_types(input_ids)` gives the
  token_type_ids: 0 up to and with the first `[SEP]`, 1 after it. The verbatim level computes the two from the ids in the
  same way (`# Wrapper`), so that the tokenizer runs once per pair. A literal `[SEP]` in the query would end the query
  part early at the verbatim level (the fast tokenizer splits added tokens out of the text); the port has no added
  tokens (see text_langid), so this input is not in the case.
- The post UDFs take only the logits, `args=BYTES`. The e2e bench passes no extra arguments.
- `model.json`: `input_ids` from `pre($0, $1)`, `attention_mask` from `mask(input_ids)`, `token_type_ids` from
  `token_types(input_ids)`, output `logits`, `post(logits)`.
- Truncation to 512 (`model_max_length`). CrossEncoder.predict truncates to the same length, so the UDFs give the same
  score as predict also for long pairs.

## What pre and post do

- Pre (verbatim): the tokenizer call of the model card ("Usage with Transformers"):
  `tokenizer([query], [passage], padding=True, truncation=True)` (unchanged except `return_tensors="np"`). `truncation=True` is `longest_first`.
  CrossEncoder.predict (sentence-transformers 6.3) makes the same call.
- Pre (port): `lib/bert_wordpiece.py` and `truncate_longest_first()`. That function is the "longest_first" rule of the
  tokenizers library (`utils/truncation.rs`), not the rule of the old slow tokenizer. The slow tokenizer removes one
  token at a time from the longer sequence. The tokenizers library cuts both sequences to half of the length when both
  are long. The two rules give different results when the query and the passage are both long. One test pair has this
  property (query 318 tokens, passage 632 tokens: 254 and 255 tokens remain).
- Post: CrossEncoder.predict applies `activation_fn` to the logits and takes column 0. For this model the activation is
  `Identity` (config.json: `sbert_ce_default_activation_function`). Thus the score is the raw logit, without a sigmoid.
  The model card shows `[8.607138 -4.320078]` for its two pairs. prepare.py checks that `activation_fn` is `Identity`.

## Agreement (CPython)

- ONNX vs torch: max abs diff 3.8e-06.
- CrossEncoder.predict vs pre + ONNX + verbatim post: 12 of 12 agree (rtol 1e-4).
- Port vs verbatim: pre, mask and token_types are the same on 12 of 12 (bit-exact). Post is the same on 12 of 12.
- The inputs include the model card pairs, accents, an emoji (`[UNK]`), Japanese and Chinese characters, tabs, newlines
  and extra spaces, a passage longer than 512 tokens, and a pair where both texts are long.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:15) |
| verbatim_post | reject | `cannot import name 'Identity' from 'nes-codon-plugins.torch.nn'` (verbatim_post.py:17) |
| port_pre | ok | |
| port_post | ok | |

The extra pre functions (`mask`, `token_types`) are not codon_diff entries. A copy of port_pre.py with each as the entry (args=BYTES, the port input_ids of inputs/pre.jsonl as rows) is ok in Codon on all rows (12 rows).

Codon reports line numbers one higher than the file. The table gives the file lines. The verbatim post uses only torch,
but the torch shim has no `nn.Identity`.

Size: port_pre 43 code lines, port_post 5 code lines. Lines changed in copied library code: 0.
