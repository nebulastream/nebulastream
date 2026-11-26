# text_zeroshot

Model: `MoritzLaurer/deberta-v3-base-zeroshot-v2.0` (DeBERTa-v3 base, NLI with 2 classes: entailment,
not_entailment). SentencePiece Unigram tokenizer with 128000 pieces. Zero-shot classification as in the model card:
`hypothesis_template = "This text is about {}"`, `multi_label=False`. The candidate labels are fixed:
`politics, economy, entertainment, environment, sports` (the 4 labels of the model card and `sports`).

## Export

- MODEL_INFERENCE makes one call per tuple. The pipeline runs the model once per pair (text, hypothesis), 5 pairs per
  text. The case gives all pairs of one text to the model in one call, as its batch.
- Export with the smallest wrapper (`PairBatch` in prepare.py), not a stock export:
  - Inputs: `input_ids` and `attention_mask`, int64 `[1, 5, sequence]`, the sequence length dynamic: the 5 pairs, padded
    to the longest of the 5 (not to 128 as before) with `[PAD]` = 0.
  - Output: `logits`, float32 `[1, 5, 2]` (entailment, not_entailment per pair).
  - The wrapper only does `input_ids[0]`, `attention_mask[0]` before the model and `logits.unsqueeze(0)` after it. No
    cast, no concatenation, no padding to a fixed length.
- Why a wrapper remains: the stock export has `[batch, sequence]` inputs. NES sets a dynamic batch to 1 (one tuple per
  call) and rejects a fixed batch above 1 at CREATE MODEL (E136). An input may have only one dynamic dimension besides
  the batch, so the number of pairs cannot be a second dynamic dimension next to the sequence length. Thus the 5 pairs
  must be a fixed dimension after a leading 1. Without the wrapper, each pair would be a tuple of its own (for example a
  table-valued UDF that gives 5 rows per text) and the post would need the 5 logits of one text again (an aggregation
  over the 5 rows), which the case does not do.
- Removed from the old wrapper (`SingleTensor`): one float32 input `[1, 1280]` (ids and masks padded to 128, cast back to
  int64 and reshaped in the model) and the flattened output `[1, 10]`.
- Truncation: the pairs are still truncated to 128 tokens (the case's limit, `truncation="only_first"`); the
  tokenizer's `model_max_length` is 512. The pipeline reference uses the same limit.
- `token_type_ids` are not in the input. The model has `type_vocab_size` 0 and does not use them.
- `config.json` gives `torch_dtype` float16. `prepare.py` loads the model (and the pipeline) in float32.
- `model.onnx` is 739 MB. ONNX against torch: max abs diff of the logits 1.3e-5 (sequence lengths 9 to 128). The
  DeBERTa relative position code gives tracer warnings (constants of the example); the ONNX model gives the torch
  logits on all input lengths.
- onnxruntime with 1 thread: about 380 ms per call for 5 x 20 tokens (before: about 2.4 s for 5 x 128 padded tokens).

## UDFs and model.json

- `pre(text)`: the input_ids `[5, sequence]` as int64 bytes. `mask(input_ids)`: the attention_mask, 1 for each id that is
  not `[PAD]` (the pairs have different lengths, so the mask has zeros). Both in port_pre.py and verbatim_pre.py.
  A literal `[PAD]` in the text would get mask 0 at the verbatim level (the fast tokenizer splits added tokens out of
  the text); the port has no added tokens, so this input is not in the case.
- `post(logits)`: unchanged (the bytes of `[1, 5, 2]` are those of `[5, 2]`). No pass-through fields.
- `model.json`: `input_ids` from `pre($0)`, `attention_mask` from `mask(input_ids)`, output `logits`, `post(logits)`.

## Pre and post: how the pipeline is split

The zero-shot-classification pipeline (transformers 5.24.1) has three steps. The case puts them as follows:

1. `preprocess()`: `ZeroShotClassificationArgumentHandler` makes the pairs `[text, hypothesis_template.format(label)]`.
   `_parse_and_tokenize()` tokenizes them with `truncation=ONLY_FIRST`. This is verbatim_pre. The pipeline tokenizes one
   pair per model call. The wrapper tokenizes all pairs in one call with the pipeline's `padding=True` (padded to the
   longest pair) and `max_length=128`.
2. `_forward()`: the model, once per pair. In NES, MODEL_INFERENCE runs the model once on the batch of all pairs.
3. `postprocess()`: the softmax of the entailment logits over the labels, and the ranking. This is verbatim_post
   (copied, with `multi_label` and the `entailment_id` property). `label2id` and the candidate labels are globals
   (`# Wrapper`).

The result is the pipeline's dict `{"labels", "scores"}` as JSON, without `"sequence"` (the input text). The query
has the text, so the post UDF takes only the logits and needs no extra argument.

## Port

- Port pre: the pairs, and the tokenizer without transformers and `tokenizers`:
  1. The normalizer that transformers 5 sets for `DebertaV2Tokenizer`: `Replace(Regex("\s{2,}|[\n\r\t]"), " ")`,
     NFC, right strip. transformers 5 does not use the normalizer of the model's `tokenizer.json` (Strip and
     Precompiled `nmt_nfkc`). The verbatim level thus maps `ﬁ` to `[UNK]`, where `tokenizer.json` gives `fi`.
  2. Metaspace (prepend U+2581, split before each U+2581).
  3. The Unigram model of `lib/sentencepiece_unigram.py` (shared with text_langid). Pieces and scores are in
     `generated/spm_deberta_v3_zeroshot.py`. The ids are the indexes of `tokenizer.json`; `[MASK]` (128000) is an added
     token.
  4. `[CLS] text [SEP] hypothesis [SEP]`, the text truncated so that the pair has at most 128 tokens, the 5 rows padded
     to the longest.
- The `\s` of Oniguruma (the regex engine of `tokenizers`) and Rust's `trim_end` use Unicode White_Space.
  Python's `\s`, `str.isspace()` and `str.rstrip()` also take U+001C..U+001F. The port thus uses the explicit set
  `WHITE_SPACE` of the lib in the regex and in `rstrip()`. Before this change, 927 of 5000 random strings gave other
  tokens.
- NFC: `unicodedata.normalize("NFC", ...)`. Codon has it (the NES `unicode` plugin).
- Port post: numpy, the softmax of the entailment column over the labels, ranking with `argsort` reversed. No max
  subtraction, as in the pipeline.

## Agreement (CPython)

- The reference is the model card's `pipeline("zero-shot-classification")` with `multi_label=False`, the template and
  labels above, and a tokenizer limited to 128 tokens.
- Pipeline against pre + ONNX + verbatim post: 13 of 13 agree (same ranking, scores within 1e-4).
- Port against verbatim: pre and mask are the same on 13 of 13 (bit-exact). Post is the same on 13 of 13.
- Port tokens against the transformers tokenizer on 5000 random strings (ASCII, Latin, combining marks, Hangul jamo,
  all kinds of whitespace, controls, emoji): the same on 5000 of 5000. `prepare.py` prints this check.
- The inputs are 12 short texts (one in German with accents, one with 3 spaces, one of 2 letters) and a long text that
  is truncated. The empty string is not an input: the pipeline raises an error for it.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:17) |
| verbatim_post | reject | `'ndarray[float32,2]' does not match expected type 'ndarray[float32,3]'` (verbatim_post.py:44, `scores = scores[..., 1]`) |
| port_pre | ok | |
| port_post | ok | |

The extra pre functions (`mask`) are not codon_diff entries. A copy of port_pre.py with each as the entry (args=BYTES, the port input_ids of inputs/pre.jsonl as rows) is ok in Codon on all rows (13 rows).

The verbatim post fails in the `multi_label` branch. That branch does not run (`multi_label = False`), but Codon
compiles it. `scores` is first a 3-dimensional array and then gets a 2-dimensional one; Codon gives a variable one type.
(Before, the first error was the `...` index on line 42, which Codon now accepts.)

Size: port_pre 28 code lines, port_post 10, lib/sentencepiece_unigram.py 104.

Time (bench.py, nes-python-udf-runner, median per row; measured on the old pre that padded to 128 and gave float32,
not measured again after the stock export):

| UDF | Codon | CPython port | CPython verbatim |
|---|---|---|---|
| pre | 220 us | 722 us | 1482 us |
| post | 4.8 us | 21.2 us | 35.8 us |

- The pre tokenizes the text once and the 5 hypotheses for each row.
- Compile time of port_pre: 12.4 s (port_post: 11.4 s to 11.9 s). Module initialization in Codon (128000 pieces and
  scores): about 140 ms, once.

## Codon gaps

- `\u` escapes (`repros/min_unicode_escapes.py`), see text_langid/NOTES.md. The lib makes its constants with `chr()`.
