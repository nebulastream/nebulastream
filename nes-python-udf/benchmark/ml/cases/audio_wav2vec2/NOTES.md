# audio_wav2vec2

Model: `facebook/wav2vec2-base-960h` (speech recognition, CTC, 32-token character vocabulary).

## Inputs

`inputs/pre.jsonl`: `[sample_rate, "<base64 of float32 little-endian samples>"]`, UDF signature
`pre(sample_rate INT64, data VARSIZED)`. The first 10 rows are the rows of audio_ast: 5 LibriSpeech clips (1.6 to 4.3 s),
silence, sine, white noise, a 0.1 s clip, and one row with sample rate 8000 (both levels raise `ValueError`). The last
row is a LibriSpeech clip of 10.76 s (1272-141231-0010), longer than the former fixed length of 5 s. The `--inputs`
option of prepare.py needs pyarrow (see audio_ast/NOTES.md).

## Export: stock, dynamic length

prepare.py exports `Wav2Vec2ForCTC` (eager attention) without a wrapper, as optimum or the transformers ONNX guide
export it: input `input_values` float32 `[batch, sequence]`, output `logits` float32 `[batch, frames, 32]`, dynamic
batch and sequence, opset 17, TorchScript exporter. NES sets the sequence length per tuple from the size of the field.
model.json: `input_values = pre($0, $1)`, output `logits`, `post(logits)`.

Removed: the `SingleTensor` wrapper (input `x`, `.logits`) and the fixed length of 5 s. Before, the pre padded with zeros
or cut to 80000 samples (`padding="max_length", max_length=80000, truncation=True`); now the verbatim pre is the model
card's call (`padding="longest"`, which pads nothing for one clip) and the port normalizes the clip as it is.

The feature extractor without padding: `do_normalize=true`, `return_attention_mask=false`; `zero_mean_unit_var_norm`
normalizes over the samples of the clip only (before, the zero padding was part of the mean and variance). The output
has one value per sample. The model needs at least 400 samples (25 ms, the receptive field of the convolutional feature
encoder): onnxruntime fails in the last convolution for 399 samples and gives 1 frame for 400. The feature extractor
does not check this. The shortest test clip (0.1 s, 1600 samples) gives 4 frames and an empty text (as the pipeline). The
long clip (10.76 s, 172160 samples) gives 537 frames and the full sentence, which the 5 s cut lost before. Frames: about
50 per second (`samples / 320`).

- onnxruntime against a fresh torch instance: max abs diff 1e-4 to 3.6e-3 on logits of magnitude up to about 36 (before,
  with the 5 s padding, up to 0.029). The argmax is equal on all frames of all inputs. prepare.py checks the argmax and a
  max abs diff below 0.1.
- model.onnx 378 MB. onnxruntime, 1 thread: about 1.3 s per call for 5 s, 3.2 s for the 10.76 s clip (shorter clips are
  faster now: the time follows the clip length, not 5 s).

## Agreement

- Pipeline: `pipeline("automatic-speech-recognition")` against pre + ONNX + verbatim post, both on the clip without
  padding: equal text on 10 of 10 inputs (now the same input to the model). The 4 non-speech clips give an empty text.
  One clip gives "PERRY" for "PARRY" in both paths.
- Port against verbatim in CPython: pre max abs diff 0 (bit-equal). Post: equal text on 10 of 10 inputs.

## Tolerances

Pre: `f32 rtol=1e-4 atol=1e-5`. The output is `(x - mean) / sqrt(var + 1e-7)` in float32 over the samples. numpy sums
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

Codon timing (codon_diff runner, first round): port_pre 3.7 ms per row, port_post 1.2 ms per row, compile about 10 s.

## Size of the port

- `port_pre.py`: 9 code lines. `port_post.py`: 16 code lines (the vocabulary is a literal list, which prepare.py checks
  against `vocab.json`).
- No copied library code. The CTC decoding follows `Wav2Vec2CTCTokenizer.convert_tokens_to_string` in plain Python.

## Codon gaps

1. numpy float32 scalar plus Python float: `x.var() + 1e-7` gives "unsupported operand type(s) for +: 'float32' and
   'float'". port_pre.py:23. Fixed with `np.float32(1e-7)` (bit-equal in CPython).
2. Precision: float32 `ndarray.var()` in Codon differs from numpy by 1e-5 to 5e-5 relative (mean is equal). This needs
   rtol=1e-4 in place of 1e-5. port_pre.py:23.
