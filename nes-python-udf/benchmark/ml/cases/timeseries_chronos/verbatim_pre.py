# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=amazon/chronos-bolt-small level=verbatim stage=pre
# Source: model card (https://huggingface.co/amazon/chronos-bolt-small):
#   forecast = pipeline.predict(context=torch.tensor(df["#Passengers"]), prediction_length=12)
# and what ChronosBoltPipeline.predict does before the model call (chronos-forecasting 2.3.2, chronos/base.py
# _prepare_and_validate_context and chronos/chronos_bolt.py predict): make a 1D tensor a batch of one, keep the last
# context-length values, float32. The lines are copied, so the UDF needs torch only, not the chronos package.
# Wrapper: the series is comma-separated text ("nan" for a missing value). MODEL_INFERENCE needs a fixed shape: the case
# keeps the last 512 values (the model takes up to 2048) and left-pads with NaN as chronos.utils.left_pad_and_stack_1D
# does for series of different lengths; the model makes the mask from the NaN. The result is [1, 512] as float32 bytes.
import torch

from chronos_bolt_small_config import CONTEXT_LENGTH  # Wrapper


def pre(series):
    context = torch.tensor([float(value) for value in series.split(",")])  # Wrapper
    # _prepare_and_validate_context
    if context.ndim == 1:
        context = context.unsqueeze(0)
    assert context.ndim == 2
    # predict
    if context.shape[-1] > CONTEXT_LENGTH:
        context = context[..., -CONTEXT_LENGTH:]
    context = context.to(dtype=torch.float32)
    # Wrapper: left_pad_and_stack_1D to the fixed length
    padding = torch.full(size=(1, CONTEXT_LENGTH - context.shape[-1]), fill_value=torch.nan)
    context = torch.concat((padding, context), dim=-1)
    return context.numpy().tobytes()  # Wrapper
