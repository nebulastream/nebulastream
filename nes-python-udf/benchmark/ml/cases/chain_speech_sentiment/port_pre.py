# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-4 atol=1e-5
# ml-case: model=facebook/wav2vec2-base-960h level=port stage=pre
# Chain stage 1 of 3 (before model A): the same code as cases/audio_wav2vec2/port_pre.py, on its 16 kHz inputs.
# Wav2Vec2FeatureExtractor without transformers (feature_extraction_wav2vec2.py, transformers 5.24.1) for one clip:
# zero_mean_unit_var_norm over the samples (no padding: the model's sequence length is dynamic).
import base64

import numpy as np

SAMPLING_RATE = 16000


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    x = np.frombuffer(base64.b64decode(data), dtype=np.float32)
    normed = (x - x.mean()) / np.sqrt(x.var() + np.float32(1e-7))  # NES: was `+ 1e-7` (Codon: no float32 + float)
    return normed.astype(np.float32).tobytes()
