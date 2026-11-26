# text_zeroshot

Model: `MoritzLaurer/deberta-v3-base-zeroshot-v2.0` (DeBERTa-v3 base, NLI with 2 classes: entailment,
not_entailment). SentencePiece Unigram tokenizer with 128000 pieces. Zero-shot classification as in the model card:
`hypothesis_template = "This text is about {}"`, `multi_label=False`. The candidate labels are fixed:
`politics, economy, entertainment, environment, sports` (the 4 labels of the model card and `sports`).

## Export

- MODEL_INFERENCE makes one call per tuple. Thus the model takes all pairs (text, hypothesis) of one text as one batch
  of fixed size, the number of candidate labels.
- Input: float32 `[1, 1280]`: per label, input_ids and attention_mask, padded to 128 with `[PAD]` = 0. The model
  reshapes it to the batch `[5, 256]`. NES needs a leading dimension of 1 (one tuple per call); an export with `[5, 256]`
  fails at CREATE MODEL (E136).
- Output: float32 `[1, 10]`: the logits `[5, 2]` (entailment, not_entailment), flattened. The bytes are the same.
- `token_type_ids` are not in the input. The model has `type_vocab_size` 0 and does not use them.
- `config.json` gives `torch_dtype` float16. `prepare.py` loads the model (and the pipeline) in float32.
- `model.onnx` is 738 MB. ONNX against torch: max abs diff of the logits 6.7e-6.
- onnxruntime with 1 thread: about 2.4 s per call (5 sequences of 128).
- `ovc` accepts the model: Parameter `x` [1, 1280].

## Pre and post: how the pipeline is split

The zero-shot-classification pipeline (transformers 5.24.1) has three steps. The case puts them as follows:

1. `preprocess()`: `ZeroShotClassificationArgumentHandler` makes the pairs `[text, hypothesis_template.format(label)]`.
   `_parse_and_tokenize()` tokenizes them with `truncation=ONLY_FIRST`. This is verbatim_pre. The pipeline tokenizes one
   pair per model call. The wrapper tokenizes all pairs in one call, padded to 128 (`padding="max_length"`), and
   gives one tensor.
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
  4. `[CLS] text [SEP] hypothesis [SEP]`, the text truncated so that the pair has 128 tokens, padding.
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
- Port against verbatim: pre is the same on 13 of 13 (bit-exact). Post is the same on 13 of 13.
- Port tokens against the transformers tokenizer on 5000 random strings (ASCII, Latin, combining marks, Hangul jamo,
  all kinds of whitespace, controls, emoji): the same on 5000 of 5000. `prepare.py` prints this check.
- The inputs are 12 short texts (one in German with accents, one with 3 spaces, one of 2 letters) and a long text that
  is truncated. The empty string is not an input: the pipeline raises an error for it.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:16) |
| verbatim_post | reject | `unsupported index type: ellipsis` (verbatim_post.py:42, `reshaped_outputs[..., [contradiction_id, entailment_id_]]`) |
| port_pre | ok | |
| port_post | ok | |

The verbatim post fails in the `multi_label` branch. That branch does not run (`multi_label = False`), but Codon
compiles it. numpy in Codon has no `...` index.

Size: port_pre 28 code lines, port_post 10, lib/sentencepiece_unigram.py 104.

Time (bench.py, nes-python-udf-runner, median per row):

| UDF | Codon | CPython port | CPython verbatim |
|---|---|---|---|
| pre | 220 us | 722 us | 1482 us |
| post | 4.8 us | 21.2 us | 35.8 us |

- The pre tokenizes the text once and the 5 hypotheses for each row.
- Compile time of port_pre: 12.4 s (port_post: 11.4 s to 11.9 s). Module initialization in Codon (128000 pieces and
  scores): about 140 ms, once.

## Codon gaps

- `\u` escapes (`repros/min_unicode_escapes.py`), see text_langid/NOTES.md. The lib makes its constants with `chr()`.
