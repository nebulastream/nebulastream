# text_langid

Model: `papluca/xlm-roberta-base-language-detection` (XLM-RoBERTa base, 20 languages). SentencePiece Unigram tokenizer
with 250002 pieces.

## Export

- Stock export (`torch.onnx.export` of the HF model as optimum or the transformers ONNX guide do it, no wrapper):
  - Inputs: `input_ids` and `attention_mask`, int64 `[batch, sequence]`, both dimensions dynamic.
  - Output: `logits`, float32 `[batch, 20]`.
- NES: one VARSIZED field per tensor. The batch is 1. The size of the field sets the sequence length of each inference.
- Removed wrapper: `SingleTensor` (one float32 input `[1, 256]`, input_ids and attention_mask padded to 128 and cast
  back to int64 in the model).
- The token ids are not padded. They are truncated to the tokenizer's `model_max_length` 512 (`truncation=True`).
  The verbatim pre is now the model card's tokenizer call (`padding=True, truncation=True`) with `return_tensors="np"`.
  Before, the wrapper padded and truncated to 128.
- `model.onnx` is 1112 MB. ONNX against torch: max abs diff of the logits 9.1e-6 (sequence lengths 2 to 218).
- onnxruntime with 1 thread: about 45 ms per call for 11 tokens (before: about 410 ms for 128 padded tokens).

## UDFs and model.json

- `pre(text)`: the input_ids as int64 bytes, without padding. `mask(input_ids)`: the attention_mask (one 1 per id), in
  the same files.
- `post(logits)`: unchanged. No pass-through fields.
- `model.json`: `input_ids` from `pre($0)`, `attention_mask` from `mask(input_ids)`, output `logits`, `post(logits)`.

## Pre and post

- Verbatim pre: the model card's `AutoTokenizer` call (the fast tokenizer, Rust `tokenizers`).
- Verbatim post: the model card's `torch.softmax`, `torch.max(preds, dim=1)` and `id2label`. The result is the model
  card's dict `{language: probability}` as JSON. `id2label` is a global (`# Wrapper`).
- Port pre: `lib/sentencepiece_unigram.py` (own code, see below) with the steps of the model's `tokenizer.json`:
  1. Precompiled normalizer (SentencePiece's `nmt_nfkc` rules).
  2. WhitespaceSplit, then Metaspace (each word starts with U+2581).
  3. Unigram model (Viterbi over the piece scores, unknown characters fused into one `<unk>`).
  4. `<s> ... </s>`, truncation to 512, no padding.
- Port post: numpy softmax and argmax.

## Tokenizer library

No pure-Python SentencePiece exists in transformers 5, and the `sentencepiece` package is not in `env.sh`. The port
follows the Rust `tokenizers` library, because the verbatim level uses the fast tokenizer.

- Vocabulary: `generated/spm_xlm_roberta_langid.py`. VOCAB has the pieces (piece i is line i), SCORES has the scores
  (`repr` of the float, line i). The ids are those of `tokenizer.json`. That file already has fairseq's ids: `<s>` 0,
  `<pad>` 1, `</s>` 2, `<unk>` 3, and SentencePiece piece i at id i + 1. Thus the port needs no offset.
- Normalizer: `generated/charsmap_xlm_roberta_langid.py`. `prepare.py` reads the 224711 rules out of the Darts
  double-array trie of `precompiled_charsmap` (`decode_charsmap()`). The module has them as one string
  `"source\0normalized\0..."`. The port keeps them in a dict instead of the trie. The longest source has 4 characters.
- The `tokenizers` normalizer works on grapheme clusters. It replaces a whole cluster shorter than 6 UTF-8 bytes with
  the rule of its shortest prefix. Else it replaces each character on its own. The port does the same.
  `graphemes()` approximates UAX #29: a Prepend character, a base character, then combining marks (Mn, Me, Mc), ZWNJ,
  ZWJ, U+0E33, U+0EB3, U+FF9E, U+FF9F, emoji modifiers and tag characters, and CR LF.
- The rules that `graphemes()` leaves out (Hangul syllable sequences, regional indicator pairs, emoji ZWJ sequences,
  Indic conjuncts) only join characters of 3 or 4 bytes. Such clusters have 6 bytes or more, and the result is the same.
- NFKC with `unicodedata.normalize` is not the same as `nmt_nfkc`, so the port does not use it. Codon has
  `unicodedata.normalize` (the NES `unicode` plugin), but the port does not need it.

Known gaps of the port:
- `unicodedata` of CPython 3.12 has Unicode 15.0. `tokenizers` has a newer version. Characters that are new in
  Unicode 15.1 or later can give other clusters.
- Added tokens in the input text (`<s>`, `<mask>`, ...) are not split off before the model.

## Agreement (CPython)

- The reference is the model card's `pipeline("text-classification")` with `top_k=1, truncation=True` (512 tokens).
- Pipeline against pre + ONNX + verbatim post: 20 of 20 agree (same language, score within 1e-4).
- Port against verbatim: pre and mask are the same on 20 of 20 (bit-exact). Post is the same on 20 of 20.
- Port tokens against the fast tokenizer on 5000 random strings: the same on 5000 of 5000. The strings mix scripts
  of the 20 languages, combining marks, compatibility characters, controls, Prepend characters, emoji and modifiers.
  `prepare.py` prints this check.
- The inputs are 17 languages, a decomposed accent (`café`), fullwidth letters, a circled digit, ligatures, an
  emoji, a tab, the empty string, and a long text of 218 tokens (before, it was truncated at 128 tokens).

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:12) |
| verbatim_post | reject | `'dim' is an invalid keyword argument for max()` (verbatim_post.py:34, the torch shim) |
| port_pre | ok | |
| port_post | ok | |

The extra pre functions (`mask`) are not codon_diff entries. A copy of port_pre.py with each as the entry (args=BYTES, the port input_ids of inputs/pre.jsonl as rows) is ok in Codon on all rows (20 rows).

Codon reports line numbers one higher than the file. The table gives the file lines.

Size: port_pre 19 code lines, port_post 11, lib/sentencepiece_unigram.py 104 (shared with text_zeroshot).

Time (bench.py, nes-python-udf-runner, median per row; measured on the old pre that padded to 128 and gave float32,
not measured again after the stock export):

| UDF | Codon | CPython port | CPython verbatim |
|---|---|---|---|
| pre | 144 us | 395 us | 161 us |
| post | 1.0 us | 14.5 us | 32.3 us |

- Compile time of port_pre: 12.0 s. Compile time of port_post (numpy only, no large module): 11.6 s. The two
  generated modules (9.3 MB and 4.4 MB of source) add less than 1 s.
- Module initialization in Codon (a dict of 250002 pieces, 250002 `float()` calls, a dict of 224711 rules): about
  330 ms, once (first round minus the steady rounds). CPython imports the port in 544 ms.

## Codon gaps

- `\u` and `\U` escapes in str literals: Codon takes them literally (`repros/min_unicode_escapes.py`).
  `codon/parser/common.cpp` `unescape()` has no case for them. The first version of the port had two errors from this:
  - The rules module had `json.dumps` literals, and `json.dumps` writes the separator and the control characters as
    `\u0000` and `\u00XX`. Codon then got one rule, and the module initialization failed (`max() arg is an empty
    sequence`). Now `prepare.py` writes the characters themselves, and the ASCII controls as `\xHH`.
  - `SPACE = "▁"` was 6 characters in Codon. Thus no text was split, and all tensors were wrong. Now the lib makes
    its character constants with `chr()`.
- `\xHH` above `\x7f` gives a raw byte in Codon, not the character. The generated modules do not use it.
