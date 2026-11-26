# audio_speaker

Model: `microsoft/wavlm-base-plus-sv` (WavLM Base+ with an x-vector head, fine-tuned on VoxCeleb1 for speaker
verification). The model gives a 512-dimensional speaker embedding per clip. Two clips are the same speaker if the cosine
similarity of the normalized embeddings is at least 0.86 (the threshold of the model card).

## Inputs

`inputs/pre.jsonl`: one row per clip, `[sample_rate, "<base64 of float32 little-endian samples>"]`. The UDF signature is
`pre(sample_rate INT64, data VARSIZED)`. 8 LibriSpeech clips (16 kHz) of three speakers:

- 1272 (the reference speaker): 1272-128104-0001, 1272-141231-0000, 1272-135031-0003, from
  `hf-internal-testing/librispeech_asr_dummy` (revision 5be91486). That dataset has only speaker 1272.
- 2277: 2277-149896-0002, 2277-149896-0006, 2277-149896-0004 (1.955 s; the others are 4.65 to 5.03 s), from
  `sanchit-gandhi/librispeech_asr_dummy` (revision 0ecd59e6, split validation.clean).
- 6930: 6930-75918-0002, 6930-75918-0008, from the same repository (split test.clean).

`inputs/reference.jsonl`: the reference clip 1272-128104-0000 (5.855 s). It is not one of the inputs.

There is no row with a wrong sample rate: a UDF exception fails the whole NES query. Both pre levels raise `ValueError`
for a sample rate other than 16000.

The parquet files need pyarrow, which env.sh does not have. The input files are committed. To make them again:
`${ML_PYTHON% python} --with pyarrow python prepare.py --inputs`.

## Pre and export: stock, dynamic length

The feature extractor config has `do_normalize=false`, `padding_value=0.0`, `padding_side="right"` and
`return_attention_mask=true`. So it only pads with zeros and makes an attention mask. For one clip, the card's
`padding=True` pads nothing: `input_values` are the samples, `attention_mask` is all ones.

prepare.py exports `WavLMForXVector` (eager attention) without a wrapper, as the transformers ONNX guide exports it with
the model's own inputs and outputs: inputs `input_values` float32 and `attention_mask` int64, both `[batch, sequence]`
with a dynamic batch and sequence; outputs `logits` and `embeddings`, float32 `[1, 512]` each. Opset 17, TorchScript
exporter. NES sets the sequence length per tuple from the size of the fields. The model takes the full clip (no cut).
model.json: `input_values = pre($0, $1)`, `attention_mask = mask(input_values)`, outputs `logits, embeddings`,
`post(embeddings)` (the post does not need `logits`, the x-vector classifier output).

- `pre()` gives `input_values` (float32 bytes), `mask()` gives `attention_mask` (int64 bytes) from the `input_values`
  field. The verbatim `mask()` calls the feature extractor on these samples and returns its `attention_mask`; the port
  returns one 1 per sample.
- Removed: the `SingleTensor` wrapper (input `x`, output `.embeddings`), the fixed length of 4 s (cut or zero padding to
  64000 samples) and the drop of the attention mask.
- The stock export with `attention_mask` works now: onnxruntime against torch (with the mask) at 1.955 s, 4.8 s and
  5.9 s: max abs diff below 5e-6. A test with a partial mask (zeros after 50000 of 76960 samples) also gives 3e-6: the
  `attention_mask.sum()` length of the statistics pooling is a dynamic value in the trace, not a constant of the example
  (the former NOTES expected a constant). With an all-ones mask, torch gives the same embeddings with and without the
  mask (diff 0).
- What remains: the statistics pooling loops over the batch in Python (`for i, length in enumerate(...)`), so the trace
  has batch 1 in its outputs (`[1, 512]`). NES calls the model with batch 1, so this does not matter for NES; a stock
  export for batches larger than 1 needs a fixed loop or the dynamo exporter.
- The former reason for the dropped mask (GroupNorm of the first convolution over the padding) is gone: there is no
  padding.

## Post

The card computes `model(**inputs).embeddings`, `torch.nn.functional.normalize(embeddings, dim=-1)`,
`CosineSimilarity(dim=-1)` of the pair, and prints "Speakers are not the same!" if the similarity is less than 0.86.

In NES, the first clip of the pair is a stored reference speaker. prepare.py writes its embeddings (torch, not
normalized, after the same pre-processing: the full clip of 5.855 s with its mask) as a list literal to `generated/speaker_wavlm_reference.py`. The
post UDF takes the embeddings of the input, normalizes the pair, computes the cosine similarity and returns
`{"similarity": <float>, "same_speaker": <bool>}` as JSON. `same_speaker` is `not (similarity < 0.86)`, the card's
decision. The post needs no extra arguments in the e2e bench.

The port follows torch: `normalize` divides by `max(norm, 1e-12)`; `CosineSimilarity` divides each vector by
`max(norm, 1e-8)` and sums the product. torch compares the float32 similarity with float32(0.86) and the port compares a
float64 with 0.86. This difference changes a decision only for a similarity between 0.86 and 0.8600000143.

## Export size and time

- ONNX size 384 MiB. onnxruntime against a fresh torch instance: max abs diff 4.9e-6 (8 inputs).
- onnxruntime, one thread: about 1.4 s per call for a 4.8 s clip (the time follows the clip length now).

## Agreement

`expected/e2e.jsonl`: per input, the card's code on the pair [full reference clip, full input clip] (`padding=True`,
with the attention mask) against pre (full clip, mask) + ONNX + verbatim post (stored reference).

- Decision: equal on 8 of 8 inputs, and correct on 8 of 8 (both paths) against the LibriSpeech speaker ids.
- Similarity: same speaker 0.958 to 0.972, speaker 2277 0.40 to 0.46, speaker 6930 0.73 to 0.76. The two paths differ by
  up to 0.022 (2277-149896-0004, the 1.955 s clip; before, with the 4 s cut, up to 0.034). The reference clip is the
  longest of each pair, so the card's reference embeddings are the stored ones. The card pads the input clip to the
  length of the reference clip; the mask removes the padding from the pooling, but not from the GroupNorm of the first
  convolution. So the card's result for the shorter clip is the one with the padding effect; the NES path has none.
- Port against verbatim in CPython: pre max abs diff 0 (bit-equal), mask equal, post similarity max abs diff 1.8e-7,
  decisions equal.

## Tolerances

Pre: exact (`f32 rtol=0 atol=0`): the pre UDF only copies samples. Post: `json rtol=1e-5 atol=1e-6` on the similarity
(numpy float32 against torch float32 differ by 1.2e-7); the decision compares exactly.

## codon_diff (Codon, PYTHON_COMPAT=1)

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre | reject | no module named 'transformers' |
| verbatim_post | ok | (the torch shim has `CosineSimilarity` now; it was a reject before) |
| port_pre | ok | |
| port_post | ok | |

`port_pre.mask` (not a codon_diff entry) checked with a separate Codon wrapper: ok, equal to CPython. Codon timing
(codon_diff runner, first round): port_pre 16 ms per row, port_post 1.5 ms per row, verbatim_post 1.5 ms per row.

## Size of the port

- `port_pre.py`: 9 code lines (with `mask()`). `port_post.py`: 11 code lines. No copied library code.
- The verbatim post compiles in Codon with the torch shim (`torch.nn.functional.normalize`, `torch.cat`, `torch.tensor`,
  `torch.frombuffer`, `CosineSimilarity`). The port needs only `np.linalg.norm`, `np.sum` and float32 arithmetic.

## Codon gaps

None for the port: both port files compile and match CPython without a change.
