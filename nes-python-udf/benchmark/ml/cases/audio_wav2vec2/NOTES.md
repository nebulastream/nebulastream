# audio_wav2vec2

Model: `facebook/wav2vec2-base-960h` (speech recognition, CTC, 32-token character vocabulary).

## Inputs

`inputs/pre.jsonl` is the same file as in audio_ast: `[sample_rate, "<base64 of float32 little-endian samples>"]`, UDF
signature `pre(sample_rate INT64, data VARSIZED)`. 5 LibriSpeech clips, silence, sine, white noise, a 0.1 s clip, and one
row with sample rate 8000 (both levels raise `ValueError`). The `--inputs` option of prepare.py needs pyarrow (see
audio_ast/NOTES.md).

## Fixed input length

NES needs a fixed shape. The pre UDF pads with zeros or cuts to 5 s (80000 samples). The verbatim level uses
`processor(audio, sampling_rate=..., padding="max_length", max_length=80000, truncation=True)` in place of the model
card's `padding="longest"`.

The feature extractor has `do_normalize=true` and `return_attention_mask=false`. With no attention mask,
`zero_mean_unit_var_norm` normalizes the whole padded vector: the zero padding is part of the mean and variance. The port
does the same.

## Export and ovc

- `SingleTensor` wraps `Wav2Vec2ForCTC` (eager attention): input `x` float32 `[1, 80000]`, output `logits` float32
  `[1, 249, 32]`.
- onnxruntime against a fresh torch instance: max abs diff 0.029 on logits of magnitude up to 36 (relative 5e-3, first
  clip). The other clips: 1e-4 to 4e-3. The argmax is equal on all frames of all inputs. prepare.py checks the argmax
  and a max abs diff below 0.1.
- `ovc` accepts the model: Parameter `[1, 80000]`, Result `[1, 249, 32]`.

## Agreement

- Pipeline: `pipeline("automatic-speech-recognition")` on the clip without padding, against pre (padded to 5 s) + ONNX +
  verbatim post: equal text on 9 of 9 inputs. The 4 non-speech clips give an empty text. One clip gives "PERRY" for
  "PARRY" in both paths.
- Port against verbatim in CPython: pre max abs diff 0 (bit-equal). Post: equal text on 9 of 9 inputs.

## Tolerances

Pre: `f32 rtol=1e-4 atol=1e-5`. The output is `(x - mean) / sqrt(var + 1e-7)` in float32 over 80000 samples. numpy sums
float32 pairwise. Codon's float32 `var()` has a relative error of 1e-5 to 5e-5 (probe against the float64 variance), so
all values have a scale error of that size. rtol=1e-5 fails on 4 rows. rtol=1e-4 is still far below the change that
alters a transcription. Post: exact text compare.

## codon_diff (Codon, PYTHON_COMPAT=1)

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre | reject | no module named 'transformers' |
| verbatim_post | reject | no module named 'torch' |
| port_pre | ok | (after one `NES:` edit, see gap 1) |
| port_post | ok | |

## Size of the port

- `port_pre.py`: 12 code lines. `port_post.py`: 16 code lines (the vocabulary is a literal list, which prepare.py checks
  against `vocab.json`).
- No copied library code. The CTC decoding follows `Wav2Vec2CTCTokenizer.convert_tokens_to_string` in plain Python.

## Codon gaps

1. numpy float32 scalar plus Python float: `x.var() + 1e-7` gives "unsupported operand type(s) for +: 'float32' and
   'float'". port_pre.py:23. Fixed with `np.float32(1e-7)` (bit-equal in CPython).
2. Precision: float32 `ndarray.var()` in Codon differs from numpy by 1e-5 to 5e-5 relative (mean is equal). This needs
   rtol=1e-4 in place of 1e-5. port_pre.py:23.
