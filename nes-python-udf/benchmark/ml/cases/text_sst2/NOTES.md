# text_sst2

Model: `distilbert/distilbert-base-uncased-finetuned-sst-2-english` (DistilBERT, binary sentiment: NEGATIVE, POSITIVE).
Uncased WordPiece, the bert-base-uncased vocabulary.

## Export

- `model.onnx` is a stock export, as optimum or the transformers ONNX guide make it. `prepare.py` gives the HF model
  itself to `torch.onnx.export`, with the model's own input and output names and dynamic batch and sequence axes.
- Inputs: `input_ids` and `attention_mask`, int64 `[batch, sequence]`. DistilBERT takes no `token_type_ids`.
- Output: `logits`, float32 `[batch, 2]`.
- Removed wrapper: before, the model took one float32 tensor `[1, 256]` (ids and mask, padded to 128) and cast it to
  int64. Nothing of it is left.
- ONNX size: 268 MB. onnxruntime, 1 thread: about 25 ms per call for 7 tokens, 175 ms for 114 tokens (shared machine).
- `stock_export.py` and `port_pre_stock.py` are merged into the case: `prepare.py` makes the stock export, and
  `port_pre.py` has the int64 pre.

## UDFs and model.json

- `pre(text)`: the token ids as int64 bytes, not padded, truncated to the model's 512 positions.
- `mask(input_ids)`: the attention mask, one int64 1 per id.
- `post(logits)`: unchanged, `args=BYTES`. `inputs/post.jsonl` rows are `[{"b64": logits}]`.
- `model.json`: `input_ids = pre($0)`, `attention_mask = mask(input_ids)`, output `logits`, `post(logits)`.

## query_stock.test

The test stays. It runs `model.onnx` with the port UDFs of the case (`port_pre.pre`, `port_pre.mask`,
`port_post.post`) in one NES query, as `model.json` describes. Result: PASSED (6 rows), with the labels and scores of
before. Run command: see the header of the test.

## Agreement (CPython)

- ONNX vs torch: max abs diff of the logits 5.0e-6.
- Pipeline (`text-classification`, `truncation=True`) vs pre + ONNX + verbatim post: 14 of 14 agree.
- Port vs verbatim: the model inputs are the same on 14 of 14 (bit-exact). Post is the same on 14 of 14.
- No input has more than 510 word pieces, so the truncation is not tested (the longest input has 114 tokens).

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:12) |
| verbatim_post | ok | (torch shim) |
| port_pre | ok | |
| port_post | ok | |

Codon reports line numbers one higher than the file. The table gives the file lines. In the pre files, codon_diff runs only the entry
`pre`. `mask` runs in Codon in `query_stock.test`.

Size: port_pre 17 code lines, port_post 9 code lines.

## Codon gap found with the stock export

`len()` of an `ndarray.tobytes()` value inside one program counts UTF-8 characters, not bytes
(`repros/min_tobytes_len.py`). Thus `mask(pre(text))` in one Codon program gives too few ones. In NES, `pre` and
`mask` are separate UDFs, and `mask` gets its argument as BYTES with the correct length. The case is not affected.
