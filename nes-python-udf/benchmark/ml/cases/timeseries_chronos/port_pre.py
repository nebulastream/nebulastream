# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=amazon/chronos-bolt-small level=port stage=pre
# ChronosBoltPipeline.predict before the model call, with numpy: parse the comma-separated series ("nan" = missing),
# keep the last CONTEXT_LENGTH (512) values as float32, left-pad with NaN to [1, 512].
import numpy as np

from chronos_bolt_small_config import CONTEXT_LENGTH


def pre(series):
    context = np.array([float(value) for value in series.split(",")], dtype=np.float32)[-CONTEXT_LENGTH:]
    padded = np.full(CONTEXT_LENGTH, np.nan, dtype=np.float32)
    padded[CONTEXT_LENGTH - len(context):] = context
    return padded.tobytes()
