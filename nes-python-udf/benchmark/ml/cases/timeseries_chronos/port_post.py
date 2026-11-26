# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-6 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=amazon/chronos-bolt-small level=port stage=post
# ChronosBoltPipeline.predict_quantiles with numpy: pick the rows of the levels 0.1, 0.5 and 0.9 from quantile_preds
# [9, 64]; the mean is the median, as in the pipeline.
import json

import numpy as np

from chronos_bolt_small_config import PREDICTION_LENGTH, QUANTILES

QUANTILE_LEVELS = [0.1, 0.5, 0.9]


def post(data):
    quantile_preds = np.frombuffer(data, dtype=np.float32).reshape(len(QUANTILES), PREDICTION_LENGTH)
    result = {}
    for level in QUANTILE_LEVELS:
        result[str(level)] = [float(value) for value in quantile_preds[QUANTILES.index(level)]]
    result["mean"] = result["0.5"]
    return json.dumps(result)
