# audio_speaker

Model: `microsoft/wavlm-base-plus-sv` (WavLM Base+ with an x-vector head, fine-tuned on VoxCeleb1 for speaker
verification). The model gives a 512-dimensional speaker embedding per clip. Two clips are the same speaker if the cosine
similarity of the normalized embeddings is at least 0.86 (the threshold of the model card).

## Inputs

`inputs/pre.jsonl`: one row per clip, `[sample_rate, "<base64 of float32 little-endian samples>"]`. The UDF signature is
`pre(sample_rate INT64, data VARSIZED)`. 8 LibriSpeech clips (16 kHz) of three speakers:

- 1272 (the reference speaker): 1272-128104-0001, 1272-141231-0000, 1272-135031-0003, from
  `hf-internal-testing/librispeech_asr_dummy` (revision 5be91486). That dataset has only speaker 1272.
- 2277: 2277-149896-0002, 2277-149896-0006, 2277-149896-0004 (1.955 s, so the pre UDF pads it), from
  `sanchit-gandhi/librispeech_asr_dummy` (revision 0ecd59e6, split validation.clean).
- 6930: 6930-75918-0002, 6930-75918-0008, from the same repository (split test.clean).

`inputs/reference.jsonl`: the reference clip 1272-128104-0000 (5.855 s). It is not one of the inputs.

There is no row with a wrong sample rate: a UDF exception fails the whole NES query. Both pre levels raise `ValueError`
for a sample rate other than 16000.

The parquet files need pyarrow, which env.sh does not have. The input files are committed. To make them again:
`${ML_PYTHON% python} --with pyarrow python prepare.py --inputs`.

## Pre: fixed length

The feature extractor config has `do_normalize=false`, `padding_value=0.0`, `padding_side="right"` and
`return_attention_mask=true`. So it only pads with zeros and makes an attention mask.

NES needs a fixed shape. The pre UDF cuts to 4 s (64000 samples) or pads with zeros on the right. The verbatim level calls
`feature_extractor(audio, sampling_rate=..., padding="max_length", max_length=64000, truncation=True)` in place of the
card's `padding=True`. 4 s keeps most of the speaker information of the LibriSpeech clips (7 of 8 inputs are longer than
4 s) and keeps one model call near 1 s on one thread.

The model input is only `input_values`. The attention mask is dropped, for these reasons:

- The model has `feat_extract_norm="group"`: the GroupNorm of the first convolution normalizes over all time steps, also
  over the padding. The mask cannot remove the effect of the padding there.
- With a mask, `WavLMForXVector` pools the statistics over `hidden_states[i, :length]`. A traced export records this
  length as a constant of the example input.
- For a clip of 4 s or more the mask is all ones, and the model gives the same result without it.

For a clip shorter than 4 s the model sees the zero padding as audio. The one short input (2277-149896-0004) gives
similarity 0.407 against 0.418 with the card's code: the decision is the same.

## Post

The card computes `model(**inputs).embeddings`, `torch.nn.functional.normalize(embeddings, dim=-1)`,
`CosineSimilarity(dim=-1)` of the pair, and prints "Speakers are not the same!" if the similarity is less than 0.86.

In NES, the first clip of the pair is a stored reference speaker. prepare.py writes its embeddings (torch, not
normalized, after the same pre-processing: cut to 4 s) as a list literal to `generated/speaker_wavlm_reference.py`. The
post UDF takes the embeddings of the input, normalizes the pair, computes the cosine similarity and returns
`{"similarity": <float>, "same_speaker": <bool>}` as JSON. `same_speaker` is `not (similarity < 0.86)`, the card's
decision. The post needs no extra arguments in the e2e bench.

The port follows torch: `normalize` divides by `max(norm, 1e-12)`; `CosineSimilarity` divides each vector by
`max(norm, 1e-8)` and sums the product. torch compares the float32 similarity with float32(0.86) and the port compares a
float64 with 0.86. This difference changes a decision only for a similarity between 0.86 and 0.8600000143.

## Export and ovc

- `SingleTensor` wraps `WavLMForXVector` (eager attention): input `x` float32 `[1, 64000]`, output `embeddings` float32
  `[1, 512]`. ONNX size 384 MiB.
- onnxruntime against a fresh torch instance: max abs diff 5.1e-6 (8 inputs).
- onnxruntime, one thread: about 1.2 s per call (4 s clip; measured while other jobs ran on the machine).
- `ovc` accepts the model: Parameter `[1, 64000]`, Result `[1, 512]`.

## Agreement

`expected/e2e.jsonl`: per input, the card's code on the pair [full reference clip, full input clip] (`padding=True`,
with the attention mask) against pre (4 s) + ONNX + verbatim post (stored reference).

- Decision: equal on 8 of 8 inputs, and correct on 8 of 8 (both paths) against the LibriSpeech speaker ids.
- Similarity: same speaker 0.955 to 0.980, speaker 2277 0.41 to 0.47, speaker 6930 0.72 to 0.79. The two paths differ by
  up to 0.034 (6930-75918-0002), because the clips are cut to 4 s.
- Port against verbatim in CPython: pre max abs diff 0 (bit-equal), post similarity max abs diff 1.2e-7, decisions equal.

## Tolerances

Pre: exact (`f32 rtol=0 atol=0`): the pre UDF only copies samples. Post: `json rtol=1e-5 atol=1e-6` on the similarity
(numpy float32 against torch float32 differ by 1.2e-7); the decision compares exactly.

## codon_diff (Codon, PYTHON_COMPAT=1)

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre | reject | no module named 'transformers' |
| verbatim_post | reject | cannot import name 'CosineSimilarity' from the torch shim (`torch.nn`) |
| port_pre | ok | |
| port_post | ok | |

## Size of the port

- `port_pre.py`: 9 code lines. `port_post.py`: 11 code lines. No copied library code.
- The verbatim post fails in Codon only at `torch.nn.CosineSimilarity`: the torch shim has `torch.nn.functional.normalize`,
  `torch.cat`, `torch.tensor` and `torch.frombuffer`, but no `CosineSimilarity` (the later lines are not checked). The
  port needs only `np.linalg.norm`, `np.sum` and float32 arithmetic.

## Codon gaps

None for the port: both port files compile and match CPython without a change.
