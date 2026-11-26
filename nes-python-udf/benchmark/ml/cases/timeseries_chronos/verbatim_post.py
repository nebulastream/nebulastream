# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-6 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=amazon/chronos-bolt-small level=verbatim stage=post
# Source: chronos-forecasting 2.3.2, chronos/chronos_bolt.py ChronosBoltPipeline.predict (after the model call, one block:
# prediction_length = the model's 64) and predict_quantiles (quantile_levels [0.1, 0.5, 0.9], a subset of the training
# levels, so no interpolation), as the model card's pipeline.predict / predict_quantiles. The model already rescales
# its output (InstanceNorm.inverse is in ChronosBoltModelForForecasting.forward).
# Wrapper: quantile_preds [1, 9, 64] arrive as float32 bytes; the result is JSON {"0.1": [64 values], "0.5": [...],
# "0.9": [...], "mean": [...]}.
import json

import numpy as np
import torch

from chronos_bolt_small_config import PREDICTION_LENGTH, QUANTILES  # Wrapper


class Pipeline:  # Wrapper: the pipeline's properties without loading config.json (a UDF reads no files)
    quantiles = QUANTILES
    model_prediction_length = PREDICTION_LENGTH


pipeline = Pipeline()  # Wrapper: the methods' self


def post(data):
    quantile_preds = torch.from_numpy(np.frombuffer(data, dtype=np.float32).copy()).reshape(1, len(QUANTILES), -1)  # Wrapper
    prediction_length = pipeline.model_prediction_length
    quantile_levels = [0.1, 0.5, 0.9]
    # predict
    predictions = [quantile_preds]
    prediction = torch.cat(predictions, dim=-1)[..., :prediction_length].to(dtype=torch.float32, device="cpu")
    # predict_quantiles
    predictions = prediction.detach().swapaxes(1, 2)
    training_quantile_levels = pipeline.quantiles
    assert set(quantile_levels).issubset(set(training_quantile_levels))
    quantiles = predictions[..., [training_quantile_levels.index(q) for q in quantile_levels]]
    mean = predictions[:, :, training_quantile_levels.index(0.5)]
    result = {str(level): quantiles[0, :, i].tolist() for i, level in enumerate(quantile_levels)}  # Wrapper
    result["mean"] = mean[0].tolist()  # Wrapper
    return json.dumps(result)  # Wrapper
