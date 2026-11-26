# timeseries_chronos

Model: `amazon/chronos-bolt-small` (Chronos-Bolt, T5 encoder-decoder, 48M parameters). Time-series forecasting: one
forward pass gives 9 quantiles (0.1 ... 0.9) for the next 64 steps. There is no sampling loop. The pipeline repeats the
model only for a prediction length above 64; the case uses 64.

## Reference environment

- prepare.py needs `chronos-forecasting==2.3.2` (model class and reference pipeline). It works with torch 2.15 and
  transformers 5.24.1 of env.sh. env.sh is not changed. Run:
  `source ../../env.sh && ${ML_PYTHON% python} --with chronos-forecasting==2.3.2 python prepare.py`
- The verbatim UDFs copy the lines of the pipeline and need torch only, so codon_diff's reference CPython (env.sh) can
  run them.
- The reference pipeline runs in float32 on the CPU. The model card uses `torch_dtype=torch.bfloat16` on CUDA.

## Inputs

`inputs/pre.jsonl`: one VARSIZED argument per row, the series as comma-separated decimal text, `nan` for a missing value
(for example `"112.0,118.0,nan,129.0"`).

Why text and not base64 float32: NES has no array type, so a series arrives as one VARSIZED field. A stream user gets it
from a CSV or JSON source, or from a window that joins values to a string. Comma-separated text is what these give, a
person can read and write it, and a missing value has a natural spelling. Base64 float32 needs a binary encoder at the
producer. The parsing (split, float) is part of the pre work, as in a real deployment.

14 series (lengths 5 to 1000):

- `air_passengers`: the AirPassengers series of the model card (144 monthly values, downloaded from the model card's URL,
  cached in `$ML_MODELS/timeseries_chronos/`).
- Synthetic (numpy seed 0): sine + trend + noise (300), hourly with a daily season (512, exactly the context length),
  weekly season (1000, longer than the context), step change (200), missing values (240: 20 single NaN and a gap of
  20), short (20), very short (5, shorter than one patch of 16), constant (100), random walk (400), exponential growth
  (150), intermittent demand (200, mostly zeros), large negative offset (-1e5, 256), sawtooth (300).

## Pre, model, post

- Pre (ChronosBoltPipeline.predict before the model call): parse, make a batch of one, keep the last values, float32,
  then left-pad with NaN to 512 (as `chronos.utils.left_pad_and_stack_1D` does for series of different lengths).
- Context length: the model takes up to 2048 values. The case uses a fixed 512 (MODEL_INFERENCE needs a fixed shape;
  512 is 4x less encoder work). Left-padding with NaN gives the same result as the unpadded series: the padded patches
  have attention mask 0, the instance norm ignores NaN, and the patch alignment from the right stays the same.
- Model: the mask (`~isnan`), the instance normalization (mean and std of the observed values), the patching, the T5
  encoder and decoder, and the inverse normalization are all in `ChronosBoltModelForForecasting.forward`. So they stay
  in the exported graph, and pre and post do no scaling.
- Post (predict and predict_quantiles): select the rows of the levels 0.1, 0.5 and 0.9 from `quantile_preds` [1, 9, 64].
  The mean is the median, as in the pipeline. JSON: `{"0.1": [64], "0.5": [64], "0.9": [64], "mean": [64]}`.
- Pre and post are small: Chronos-Bolt does almost all of its processing in the model forward. The pre work is the text
  parsing of up to 512 numbers (more for a longer series).
- The post needs no extra arguments of the input row.

## Export and ovc

- `model.onnx`: input `context` float32 [1, 512] (NaN for missing and padding), output `quantile_preds` float32
  [1, 9, 64]. 182 MiB. torch.onnx.export (TorchScript, opset 17).
- The export wrapper (`ExportWrapper` in prepare.py) replaces three submodules with equivalent ones:
  1. `InstanceNorm`: `torch.nanmean` has no ONNX symbolic ("Exporting the operator 'aten::nanmean' to ONNX opset version
     17 is not supported"). Replaced by sum / count over the observed values, with the same rules (no observed value:
     loc 0, scale 1; scale 0: eps).
  2. `Patch`: the exported `unfold` gives a graph that onnxruntime rejects ("MatMul: Incompatible dimensions"). For a
     length that is a multiple of 16 with stride 16, unfold is a reshape.
  3. The shared embedding: `torch.full((b, 1), token_id)` of the [REG] and decoder start tokens is traced as a float
     constant, and onnxruntime rejects it as a Gather index. A cast to int64 in front of the embedding fixes it.
- onnxruntime against the original (not replaced) torch model, all 14 inputs: max abs diff 1.1e-6 relative to the
  largest output value.
- `ovc` accepts the model: Parameter [1, 512] f32, Result [1, 9, 64]. Not checked: OpenVINO's results with NaN in the
  input (the model uses IsNaN on the input).
- onnxruntime, 1 thread: about 40 to 75 ms per call (the machine was shared with other jobs).

## Agreement

- Pipeline (`predict_quantiles(torch.tensor(series), prediction_length=64, quantile_levels=[0.1, 0.5, 0.9])` on the raw
  series) against pre + ONNX + verbatim post: 13 of 14 agree, max diff 8.3e-7 relative to the largest value.
- The 1000-value series differs (5.2e-3 relative): the pipeline uses its last 2048 values, the case its last 512.
  Against the pipeline on the last 512 values: 1.8e-7. `expected/e2e.jsonl` has both (`pipeline_last_512`).
- Port against verbatim in CPython: pre bit-equal (NaN at the same places), post bit-equal.

## codon_diff (Codon, NES build cmake-build-relwithdebinfo-libstdcxx-none)

| UDF | status | first error line |
|---|---|---|
| verbatim_pre.py | reject | `'Tensor[ndarray[float,1]]' object has no attribute 'ndim' (fc_verbatim_pre.py:24:8)` |
| verbatim_post.py | reject | `'device' is an invalid keyword argument for to() (fc_verbatim_post.py:36:105)` |
| port_pre.py | ok | |
| port_post.py | ok | |

The verbatim files use torch only, so Codon's torch shim compiles them up to the first missing feature (`Tensor.ndim`,
`Tensor.to(device=...)`). The port needed no `NES:` change.

Lines of code (no comments, no blank lines): port_pre.py 7, port_post.py 11.
