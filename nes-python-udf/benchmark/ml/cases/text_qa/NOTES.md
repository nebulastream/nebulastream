# text_qa

Model: `distilbert/distilbert-base-cased-distilled-squad` (extractive question answering, SQuAD v1.1). Cased WordPiece.

## Export and UDF design

- Stock export (`torch.onnx.export` of the HF model as optimum or the transformers ONNX guide do it, no wrapper):
  - Inputs: `input_ids` and `attention_mask` of `[CLS] question [SEP] context [SEP]`, int64 `[batch, sequence]`, both
    dimensions dynamic.
  - Outputs: `start_logits` and `end_logits`, float32 `[batch, sequence]`.
- NES: one VARSIZED field per tensor. The batch is 1. The size of the field sets the sequence length of each inference.
- Removed wrapper: `SingleTensor` (one float32 input `[1, 768]`, ids and mask padded to 384 and cast back to int64; one
  output `[1, 2, 384]`, start and end logits stacked).
- ONNX size: 261 MB. ONNX against torch: max abs diff 8.6e-6 (sequence lengths 16 to 384). onnxruntime, 1 thread: about
  150 ms per call for 101 tokens (before: about 0.7 s for 384 padded tokens).
- The pre UDFs take two arguments, `args=VARSIZED,VARSIZED`: the question and the context. `pre` gives the input_ids as
  int64 bytes without padding; `mask(input_ids)` gives the attention_mask (one 1 per id). DistilBERT takes no
  token_type_ids.
- The post UDFs take four arguments, `args=VARSIZED,VARSIZED,BYTES,BYTES`: the question, the context, `start_logits` and
  `end_logits`. `inputs/post.jsonl` rows are `[question, context, {"b64": start_logits}, {"b64": end_logits}]`. The e2e
  bench passes the question and the context through to the post (`model.json`: `post($0, $1, start_logits,
  end_logits)`).
- The context is truncated to the first window: `384 - 3 - len(question tokens)` context tokens. The pipeline makes more
  windows (doc_stride 128) for a longer context; the UDFs use only the first.

## The pipeline is not in transformers 5

transformers 5.24.1 (env.sh) has no `question-answering` pipeline. The model card uses it. Therefore:

- The reference (`pipeline` in `expected/e2e.jsonl`) is `pipeline("question-answering")` of transformers 4.57.6.
  `prepare.py` runs `pipeline_reference.py` in a second uv environment (`PIPELINE_PYTHON`: torch 2.15.0,
  transformers 4.57.6). env.sh is not changed.
- `verbatim_pre.py` is the tokenizer call of the 4.57.6 pipeline's `preprocess()` (now without padding, as in the
  pipeline).
- `verbatim_post.py` is the 4.57.6 pipeline's `postprocess()` (fast-tokenizer branch), with `get_answer()` and
  `get_indices()` as functions. `select_starts_ends()` comes from transformers 5
  (`pipelines/document_question_answering.py`, the same function). The pipeline can be split into pre and post, so the
  docs' argmax decoding is not the verbatim level.
- `expected/e2e.jsonl` also has `argmax_decode`: the model card's TensorFlow example (`start_logits.argmax`,
  `end_logits.argmax`, `tokenizer.decode` of the tokens between) on the ONNX logits.

## What the post does

1. Softmax of the start logits and of the end logits over the context tokens and `[CLS]` (the other tokens get -10000).
   Then `[CLS]` gets probability 0.
2. The score of a span is p(start) * p(end), for end >= start and at most 15 tokens.
3. The 12 best spans (`top_k * 2 + 10`) are aligned to whole words: from the first character of the start token's word
   to the last character of the end token's word.
4. Spans with the same text (case-insensitive) add their scores. The answer is the span with the highest score:
   `{"score", "start", "end", "answer"}` with character offsets in the context.

- Verbatim post: the fast tokenizer gives the words (`token_to_word`, `word_to_chars`) and the p_mask.
- Port post: the slow tokenizer (`lib/bert_wordpiece.py`, `do_lower_case=False`) tokenizes the context again.
  `tokenize_with_offsets()` finds each word of the basic tokenizer in the context and skips the characters that the
  tokenizer drops. A word of the basic tokenizer is a word of the fast tokenizer (whitespace and punctuation split, CJK
  characters alone). The question is tokenized again only to get its length. The spans are a double loop and
  `heapq.nlargest(12, ...)` (the pipeline uses an outer product, `triu`/`tril` and `argpartition`).
- The vocabulary module is `generated/vocab_distilbert_base_cased_squad.py`.

## Agreement (CPython)

- ONNX vs torch: max abs diff 8.6e-06 on the logits.
- Pipeline (4.57.6, unpadded input) vs pre + ONNX + verbatim post: 13 of 13 agree (same answer and offsets, score
  within rtol 1e-4).
- Argmax decoding (model card TF example) vs pipeline answer text: 9 of 13. The 4 differences are the decoding, not the
  span: `1, 250, 000`, `O ' Neil - Smith`, `a [UNK] emoji`, and the soft hyphen that `decode` drops. The pipeline gives
  the context text with character offsets.
- Port vs verbatim: pre and mask are the same on 13 of 13 (bit-exact). Post is the same on 13 of 13 (score rtol 1e-5).
- The inputs include the two model card examples, accents and a soft hyphen (a control character that the tokenizer
  drops), numbers with commas, an emoji (`[UNK]`), CJK, tabs, newlines and extra spaces in the question, apostrophes and
  hyphens, and a context of 521 tokens that is truncated (the answer is in the first window).
- Limit of the port offsets: an input that NFC normalisation changes (decomposed accents) is not handled. No such input
  is in the case.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:15) |
| verbatim_post | reject | `no module named 'transformers'` (verbatim_post.py:22) |
| port_pre | ok | |
| port_post | ok | |

The extra pre functions (`mask`) are not codon_diff entries. A copy of port_pre.py with each as the entry (args=BYTES, the port input_ids of inputs/pre.jsonl as rows) is ok in Codon on all rows (13 rows).

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 21 code lines, port_post 57 code lines. Lines changed in copied library code: 0. No `# NES:` changes.
