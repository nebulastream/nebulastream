# audio_ast

Model: `MIT/ast-finetuned-audioset-10-10-0.4593` (Audio Spectrogram Transformer, AudioSet tagging, 527 labels).

## Inputs

`inputs/pre.jsonl`: one row per clip, `[sample_rate, "<base64 of float32 little-endian samples>"]`. The UDF signature is
`pre(sample_rate INT64, data VARSIZED)`.

- 5 LibriSpeech clips (1.6 s to 4.3 s) from `hf-internal-testing/librispeech_asr_dummy` (parquet, revision 5be91486).
- Synthetic clips: 1 s silence, 2 s 440 Hz sine (amplitude 0.5), 1 s white noise (seed 0, sigma 0.1), a 0.1 s clip.
- One row with sample rate 8000. Both levels raise `ValueError`. codon_diff counts two errors as equal.

The parquet file needs pyarrow, which env.sh does not have. `inputs/pre.jsonl` is committed. To make it again:
`${ML_PYTHON% python} --with pyarrow python prepare.py --inputs`. The audio_wav2vec2 case uses the same rows.

## Verbatim reference path

torchaudio is not installed, so `ASTFeatureExtractor` uses the numpy path of `transformers.audio_utils`: Kaldi-style
log-mel filter bank, 128 mel bins, 400-sample frames, 160-sample hop, 512-point FFT, symmetric Hann window (not the povey
window: the numpy path uses `window_function(400, "hann", periodic=False)`), pre-emphasis 0.97, DC offset removal, no
dither. This path is deterministic. prepare.py asserts that torchaudio is absent.

## Export and ovc

- `SingleTensor` wraps `ASTForAudioClassification` (eager attention): input `x` float32 `[1, 1024, 128]`, output
  `logits` float32 `[1, 527]`. The 1024 frames stay: the position embeddings of the model are fixed for 1024 frames.
- The trace uses the first speech clip. onnxruntime against a fresh torch instance: max abs diff 1.6e-5.
- `ovc` accepts the model: Parameter `[1, 1024, 128]`, Result `[1, 527]`.
- One pre output is 512 KiB (131072 float32 values).

## Agreement

- Pipeline: `pipeline("audio-classification")` with `top_k=5, function_to_apply="sigmoid"` against pre + ONNX + verbatim
  post: the same 5 labels on 9 of 9 inputs, scores within 1e-4. The config has no `problem_type`, so the pipeline default
  is softmax. AudioSet is multi-label, so the case uses sigmoid explicitly.
- Port against verbatim in CPython: pre max abs diff 0 (bit-equal). Post max abs score diff 1.5e-8 (numpy exp against
  torch sigmoid). The labels are equal.

## Tolerances

Pre: `f32 rtol=1e-5 atol=1e-5`. The values are normalized log-mel energies, about -2 to 2. The FFT runs in float64, but
the reference stores it in a complex64 array. The rounding of a different FFT implementation is therefore about 1e-7
relative in power, and about 1e-8 after the log and the normalization. A wrong window, filter bank or frame count gives
errors above 1e-2. A Codon run with the blockers replaced (see below) was bit-equal even at atol 0.

## codon_diff (Codon, PYTHON_COMPAT=1)

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre | reject | no module named 'transformers' |
| verbatim_post | reject | no module named 'torch' |
| port_pre | ok (E127) | before E127: reject, `cblas_ddot, cblas_dgemm, cblas_dgemv, cblas_dsyrk, cnp_log_float64` |
| port_post | ok | |

## Size of the port

- `port_pre.py`: 42 code lines. `port_post.py`: 10 code lines. `generated/labels_audioset.py` holds the 527 labels.
- `lib/hf_audio_utils.py`: transformers 5.24.1 `audio_utils.py`, 8 functions copied verbatim (222 code lines). 21 edits
  are marked `NES:` (25 original lines). 17 of these edits only make Codon compile the code. port_pre still does not run.

## Codon gaps

Compile errors, in the order Codon showed them (each fixed with a `NES:` edit in `lib/hf_audio_utils.py`):

1. No `warnings` module: `import warnings` and `warnings.warn(...)`, lib/hf_audio_utils.py:22, :211.
2. Union annotation `dtype: str | np.dtype` is rejected ("unsupported operand type(s) for |"), lib/hf_audio_utils.py:130.
3. `np.dtype` as an annotation is "not a type expression", lib/hf_audio_utils.py:304.
4. Annotation `-> float | np.ndarray` makes the result a Union that `np.linspace` does not take, lib/hf_audio_utils.py:27, :63.
5. Optional parameters (`x: int | None = None`) are not narrowed after `if x is None` (np.zeros, np.empty, ndarray
   arithmetic get an Optional), lib/hf_audio_utils.py:225, :290, :291, :296, :297, :299, :302, :500, :551.
6. `np.pad` with `pad_width` as a list of tuples: "expected tuple type", lib/hf_audio_utils.py:431.
7. Conditional choice between two functions (`np.fft.rfft if onesided else np.fft.fft`), lib/hf_audio_utils.py:445.
8. A variable keeps one type: `spectrogram` changes from complex64 to float64 to float32 arrays, lib/hf_audio_utils.py:442, :491.
9. A local variable with the name of its own function (`spectrogram` in `spectrogram()`), first assigned under an `if`,
   resolves to the function, lib/hf_audio_utils.py:468.
10. `print` is not in the NES runtime ABI (`seq_print_full`), lib/hf_audio_utils.py:211 (in place of warnings.warn).

Runtime ABI blockers (fixed in E127: plugins `blas` and `numpy`, float32 libm functions; gap 13 fixed in the fork):

11. `np.dot` / matmul on float64 needs `cblas_ddot`, `cblas_dgemm`, `cblas_dgemv`, `cblas_dsyrk`. The ABI has only
    `cblas_sdot`. lib/hf_audio_utils.py:474.
12. A numpy ufunc on a plain array variable (`np.log(a)`, also `np.exp`, `np.sin`, `np.log10`, float32 and float64) calls
    a `cnp_*` kernel that is not in the ABI. lib/hf_audio_utils.py:478 (`np.log(spectrogram)`). A ufunc on an expression (`np.log(a + 0.0)`, `np.exp(-a)`) is fused into a loop and compiles.

Found with probes outside the case (not in the status):

13. Wrong result without an error: `np.abs(complex_array, dtype=np.float64)` returns abs of the real part only.
    lib/hf_audio_utils.py:469 uses this call. It gives wrong spectra after gaps 11 and 12 are removed.
14. `np.abs` on complex64 without `dtype` needs `hypotf`, which is not in the ABI.

In a scratch copy, gaps 11, 12 and 13 were replaced: `np.dot` by a broadcast loop, `np.log`/`np.exp` by `math.log`/`math.exp`
loops, and `np.abs` by `sqrt(real**2 + imag**2)`. That port_pre was `ok` and bit-equal to CPython on all 10 rows. Codon's
`np.fft.rfft`, `np.hanning`, `np.linspace` and the frame loop give the same values as numpy.
