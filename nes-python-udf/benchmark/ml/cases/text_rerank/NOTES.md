# text_rerank

Model: `cross-encoder/ms-marco-MiniLM-L6-v2` (retrieval reranking, MS MARCO). A cross-encoder gives one relevance score
for a (query, passage) pair. Uncased WordPiece, the vocabulary of bert-base-uncased.

## Export and UDF design

- Input: float32 `[1, 1536]`: input_ids, attention_mask and token_type_ids of `[CLS] query [SEP] passage [SEP]`, padded
  to 512. BERT needs the token types for a pair (0 for the query part, 1 for the passage part).
- Output: float32 `[1, 1]` (the logit).
- ONNX size: 91 MB. onnxruntime, 1 thread: about 0.33 s per call (512 tokens, shared machine).
- The pre UDFs take two arguments, `args=VARSIZED,VARSIZED`: the query and the passage.
- The post UDFs take only the logits, `args=BYTES`. The e2e bench passes no extra arguments.
- Length 512 is `model_max_length`. CrossEncoder.predict truncates to the same length, so the UDFs give the same score
  as predict also for long pairs. A length of 256 makes the model about 2 times faster, but long pairs then get other
  scores than predict.

## What pre and post do

- Pre (verbatim): the tokenizer call of the model card ("Usage with Transformers"):
  `tokenizer([query], [passage], padding=..., truncation=True)`. `truncation=True` is `longest_first`.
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

- ONNX vs torch: max abs diff 4.8e-06.
- CrossEncoder.predict vs pre + ONNX + verbatim post: 12 of 12 agree (rtol 1e-4).
- Port vs verbatim: pre is the same on 12 of 12 (bit-exact). Post is the same on 12 of 12.
- The inputs include the model card pairs, accents, an emoji (`[UNK]`), Japanese and Chinese characters, tabs, newlines
  and extra spaces, a passage longer than 512 tokens, and a pair where both texts are long.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:15) |
| verbatim_post | reject | `cannot import name 'Identity' from 'nes-codon-plugins.torch.nn'` (verbatim_post.py:17) |
| port_pre | ok | |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines. The verbatim post uses only torch,
but the torch shim has no `nn.Identity`.

Size: port_pre 43 code lines, port_post 5 code lines. Lines changed in copied library code: 0.
