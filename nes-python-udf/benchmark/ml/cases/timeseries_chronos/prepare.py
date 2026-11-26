# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the timeseries_chronos case: model, ONNX export, config module, inputs and end-to-end expectations.

Run: source ../../env.sh && ${ML_PYTHON% python} --with chronos-forecasting==2.3.2 python prepare.py
(chronos-forecasting is not in env.sh: only prepare.py needs it, for the model class and the reference pipeline. The
verbatim UDFs copy the pipeline's lines and need torch only.)
- Model: amazon/chronos-bolt-small (ChronosBoltPipeline, float32 on the CPU). One forward pass gives 9 quantiles
  (0.1 ... 0.9) for 64 steps. The instance normalization (mean and std over the observed values, NaN = missing) and its
  inverse are inside ChronosBoltModelForForecasting.forward, so they stay in the exported graph.
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 512] (the context, left-padded with NaN to
  512 values; the model makes the mask from the NaN) and one float32 output [1, 9, 64] (quantile_preds, already
  rescaled). The export replaces three submodules with equivalent, exportable ones (see ExportWrapper); the check runs
  onnxruntime against the original model.
- generated/chronos_bolt_small_config.py: context length of the case, prediction length, the model's quantile levels.
- inputs/pre.jsonl: 14 series as comma-separated text (the AirPassengers series of the model card, synthetic series).
- inputs/post.jsonl: the ONNX output on the verbatim pre-processing.
- expected/e2e.jsonl: per input, the model card's pipeline (predict_quantiles with quantile_levels [0.1, 0.5, 0.9]) on
  the raw series, and pre + ONNX + verbatim post. For a series longer than 512, the pipeline uses up to 2048 values; the
  row also has the pipeline on the last 512 values.
- Prints where the port differs from the verbatim level (in CPython).
"""

import copy
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from chronos import BaseChronosPipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
NAME = "timeseries_chronos"
MODEL = "amazon/chronos-bolt-small"
CONTEXT_LENGTH = 512
QUANTILE_LEVELS = [0.1, 0.5, 0.9]
AIR_PASSENGERS = "https://raw.githubusercontent.com/AileenNielsen/TimeSeriesAnalysisWithPython/master/data/AirPassengers.csv"


class ExportableInstanceNorm(torch.nn.Module):
    """InstanceNorm.forward/inverse of chronos_bolt.py without torch.nanmean (no ONNX symbolic in opset 17): the mean of
    the observed values as sum / count, with the same NaN rules (no observed value: loc 0, scale 1; scale 0: eps)."""

    def __init__(self, norm):
        super().__init__()
        assert not norm.use_arcsinh
        self.eps = norm.eps

    def forward(self, x, loc_scale=None):
        assert loc_scale is None
        x = x.to(torch.float32)
        observed = ~torch.isnan(x)
        count = observed.sum(dim=-1, keepdim=True).to(x.dtype)
        loc = torch.where(observed, x, 0.0).sum(dim=-1, keepdim=True) / count
        loc = torch.where(count > 0, loc, 0.0)
        variance = torch.where(observed, (x - loc).square(), 0.0).sum(dim=-1, keepdim=True) / count
        scale = torch.where(count > 0, variance.sqrt(), 1.0)
        scale = torch.where(scale == 0, self.eps, scale)
        return (x - loc) / scale, (loc, scale)

    def inverse(self, x, loc_scale, output_dtype=None):
        loc, scale = loc_scale
        return x.to(torch.float32) * scale + loc


class ReshapePatch(torch.nn.Module):
    """Patch of chronos_bolt.py for a length that is a multiple of the patch size, stride = size: unfold is a reshape.
    (The TorchScript exporter's unfold gives a graph that onnxruntime rejects: MatMul shape error.)"""

    def __init__(self, patch):
        super().__init__()
        assert patch.patch_size == patch.patch_stride
        self.size = patch.patch_size

    def forward(self, x):
        assert x.shape[-1] % self.size == 0
        return x.reshape(x.shape[0], x.shape[-1] // self.size, self.size)


class LongIds(torch.nn.Module):
    """The embedding of the [REG] and decoder start tokens. torch.full((b, 1), token_id) is traced as a float constant,
    and onnxruntime rejects a float index of Gather; the cast makes it int64 as in eager mode."""

    def __init__(self, embedding):
        super().__init__()
        self.embedding = embedding

    def forward(self, ids):
        return self.embedding(ids.to(torch.int64))


class ExportWrapper(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        model = copy.deepcopy(model)
        model.instance_norm = ExportableInstanceNorm(model.instance_norm)
        model.patch = ReshapePatch(model.patch)
        embedding = LongIds(model.shared)
        model.shared = model.encoder.embed_tokens = model.decoder.embed_tokens = embedding
        self.model = model

    def forward(self, context):
        return self.model(context=context).quantile_preds


def series_inputs():
    """(name, values) per input; NaN marks a missing value."""
    path = os.path.join(mlprep.model_dir(NAME), "AirPassengers.csv")
    if not os.path.exists(path):
        urllib.request.urlretrieve(AIR_PASSENGERS, path)
    with open(path, encoding="utf-8") as file:
        lines = file.read().splitlines()
    assert lines[0] == "Month,#Passengers", lines[0]
    air = [float(line.split(",")[1]) for line in lines[1:] if line]
    assert len(air) == 144

    rng = np.random.default_rng(0)
    t = np.arange(1000, dtype=np.float64)
    missing = 50 + 0.5 * t[:240] + 10 * np.sin(2 * np.pi * t[:240] / 24) + rng.normal(0, 2, 240)
    missing[rng.choice(240, 20, replace=False)] = np.nan
    missing[150:170] = np.nan  # a gap of 20 steps
    intermittent = np.where(rng.random(200) < 0.15, rng.poisson(5, 200) + 1, 0).astype(np.float64)
    return [
        ("air_passengers", air),
        ("sine_trend_noise", 20 + 0.05 * t[:300] + 5 * np.sin(2 * np.pi * t[:300] / 50) + rng.normal(0, 0.5, 300)),
        ("hourly_daily_season_512", 100 + 30 * np.sin(2 * np.pi * t[:512] / 24) + rng.normal(0, 3, 512)),
        ("long_weekly_season_1000", 10 + 3 * np.sin(2 * np.pi * t / 7) + 0.002 * t + rng.normal(0, 0.3, 1000)),
        ("step_change", np.concatenate([np.full(120, 10.0), np.full(80, 25.0)]) + rng.normal(0, 0.5, 200)),
        ("missing_values", missing),
        ("short_20", 5 + np.sin(t[:20] / 2)),
        ("very_short_5", [3.0, 4.0, 3.5, 5.0, 4.5]),
        ("constant", np.full(100, 7.0)),
        ("random_walk", 100 + np.cumsum(rng.normal(0, 1, 400))),
        ("exponential_growth", np.exp(t[:150] / 40)),
        ("intermittent_demand", intermittent),
        ("large_offset_negative", -1e5 + 250 * np.sin(2 * np.pi * t[:256] / 32) + rng.normal(0, 10, 256)),
        ("sawtooth", (t[:300] % 25) * 2.0 - 20),
    ]


def as_text(values):
    """The series as a stream row gives it: comma-separated decimals, "nan" for a missing value."""
    return ",".join("nan" if np.isnan(v) else repr(round(float(v), 4)) for v in values)


def forecast_json(quantiles, mean):
    """predict_quantiles' (quantiles [1, 64, 3], mean [1, 64]) as the post result."""
    result = {str(level): quantiles[0, :, i].tolist() for i, level in enumerate(QUANTILE_LEVELS)}
    result["mean"] = mean[0].tolist()
    return result


def max_rel_diff(a, b):
    """Largest |a - b| over all forecast values, relative to the largest |value| of b (at least 1)."""
    assert a.keys() == b.keys()
    diff = max(float(np.abs(np.array(a[key]) - np.array(b[key])).max()) for key in a)
    return diff / max(1.0, max(float(np.abs(np.array(b[key])).max()) for key in b))


def write_config(prediction_length, quantiles):
    path = os.path.join(mlprep.ML, "generated", "chronos_bolt_small_config.py")
    with open(path, "w", encoding="utf-8") as file:
        file.write("# Generated by cases/timeseries_chronos/prepare.py from amazon/chronos-bolt-small's config.json\n")
        file.write("# (chronos_config); CONTEXT_LENGTH is the fixed model input length of the case.\n")
        file.write(f"CONTEXT_LENGTH = {CONTEXT_LENGTH}\n")
        file.write(f"PREDICTION_LENGTH = {prediction_length}\n")
        file.write(f"QUANTILES = {quantiles!r}\n")


def main():
    pipeline = BaseChronosPipeline.from_pretrained(MODEL, device_map="cpu", torch_dtype=torch.float32)
    model = pipeline.model.eval()
    quantiles_config = list(pipeline.quantiles)
    prediction_length = pipeline.model_prediction_length
    print(f"{type(pipeline).__name__}: context length {pipeline.model_context_length}, prediction length "
          f"{prediction_length}, quantiles {quantiles_config}")
    write_config(prediction_length, quantiles_config)

    series = series_inputs()
    rows = [[as_text(values)] for _, values in series]
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), rows)

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")

    onnx_path = os.path.join(mlprep.model_dir(NAME), "model.onnx")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(rows[0][0]), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(ExportWrapper(model).eval(), (example,), onnx_path, input_names=["context"],
                      output_names=["quantile_preds"], opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    output_shape = session.get_outputs()[0].shape
    print(f"ONNX: input {session.get_inputs()[0].shape}, output {output_shape}, "
          f"{os.path.getsize(onnx_path) / 2**20:.1f} MiB")

    post_rows, expected = [], []
    max_onnx_diff, max_pre_diff, max_post_diff, pre_mismatches, post_mismatches = 0.0, 0.0, 0.0, 0, 0
    for (name, values), (text,) in zip(series, rows):
        tensor = verbatim_pre.pre(text)
        output = mlprep.run_onnx(session, tensor, (1, CONTEXT_LENGTH))
        # Reference: the original (not replaced) model on the same input tensor.
        with torch.no_grad():
            reference = model(context=torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        reference = reference.quantile_preds.numpy().ravel()
        onnx_values = np.frombuffer(output, dtype=np.float32)
        scale = max(1.0, float(np.abs(reference).max()))
        max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_values - reference).max()) / scale)
        assert np.allclose(onnx_values, reference, rtol=1e-4, atol=1e-4 * scale), name
        post_rows.append([mlprep.b64(output)])
        result = json.loads(verbatim_post.post(output))

        # The model card's pipeline on the raw series (text values as the stream gives them).
        raw = torch.tensor([float(v) for v in text.split(",")])
        quantiles, mean = pipeline.predict_quantiles(raw, prediction_length=prediction_length,
                                                     quantile_levels=QUANTILE_LEVELS)
        piped = forecast_json(quantiles.numpy(), mean.numpy())
        diff = max_rel_diff(result, piped)
        row = {"input": name, "length": len(values), "pipeline": piped, "pre_onnx_post": result,
               "pipeline_max_rel_diff": diff, "agrees": diff <= 1e-4}
        if len(values) > CONTEXT_LENGTH:
            quantiles, mean = pipeline.predict_quantiles(raw[-CONTEXT_LENGTH:], prediction_length=prediction_length,
                                                         quantile_levels=QUANTILE_LEVELS)
            last = forecast_json(quantiles.numpy(), mean.numpy())
            row["pipeline_last_512"] = last
            row["pipeline_last_512_max_rel_diff"] = max_rel_diff(result, last)
            row["agrees_last_512"] = row["pipeline_last_512_max_rel_diff"] <= 1e-4
        expected.append(row)
        print(f"  {name:26s} length {len(values):4d}: pipeline max rel diff {diff:.2e}"
              + (f", pipeline on last 512: {row['pipeline_last_512_max_rel_diff']:.2e}" if len(values) > CONTEXT_LENGTH
                 else ""))

        a = np.frombuffer(tensor, dtype=np.float32)
        b = np.frombuffer(port_pre.pre(text), dtype=np.float32)
        if a.shape != b.shape or not np.array_equal(np.isnan(a), np.isnan(b)):
            pre_mismatches += 1
            print("port pre differs (shape or NaN):", name)
        else:
            max_pre_diff = max(max_pre_diff, float(np.nanmax(np.abs(a - b))) if not np.isnan(a).all() else 0.0)
        ported = json.loads(port_post.post(output))
        if ported.keys() != result.keys():
            post_mismatches += 1
            print("port post differs (keys):", name)
        else:
            max_post_diff = max(max_post_diff, max_rel_diff(ported, result))

    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch (original model): max abs diff relative to the largest value {max_onnx_diff:.2e}")
    print(f"{len(expected)} inputs, pipeline agrees (rel diff <= 1e-4) on {sum(e['agrees'] for e in expected)}; "
          f"long series agree with the pipeline on the last 512 values: "
          f"{sum(e.get('agrees_last_512', False) for e in expected)} of "
          f"{sum('agrees_last_512' in e for e in expected)}")
    print(f"port vs verbatim: pre max abs diff {max_pre_diff:.3g} ({pre_mismatches} shape/NaN mismatches); "
          f"post max rel diff {max_post_diff:.3g} ({post_mismatches} key mismatches)")

    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    single = onnxruntime.InferenceSession(onnx_path, options, providers=["CPUExecutionProvider"])
    x = np.frombuffer(verbatim_pre.pre(rows[0][0]), dtype=np.float32).reshape(1, -1)
    single.run(None, {"context": x})
    start = time.perf_counter()
    for _ in range(20):
        single.run(None, {"context": x})
    print(f"onnxruntime, 1 thread: {(time.perf_counter() - start) / 20 * 1000:.1f} ms per call")


if __name__ == "__main__":
    main()
