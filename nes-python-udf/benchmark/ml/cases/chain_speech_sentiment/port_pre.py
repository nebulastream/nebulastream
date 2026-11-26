# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-4 atol=1e-5
# ml-case: model=facebook/wav2vec2-base-960h level=port stage=pre
# Chain stage 1 of 3 (before model A): the same code as cases/audio_wav2vec2/port_pre.py, on its 16 kHz inputs.
# Wav2Vec2FeatureExtractor without transformers (feature_extraction_wav2vec2.py, transformers 5.24.1): pad with zeros or
# cut to 5 s, then zero_mean_unit_var_norm over the whole padded vector (return_attention_mask=false: no mask, so the
# padding is part of the mean and variance), as the verbatim level does.
import base64

import numpy as np

SAMPLING_RATE = 16000
MAX_LENGTH = 5 * SAMPLING_RATE


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    audio = np.frombuffer(base64.b64decode(data), dtype=np.float32)[:MAX_LENGTH]
    x = np.zeros(MAX_LENGTH, dtype=np.float32)
    x[: len(audio)] = audio
    normed = (x - x.mean()) / np.sqrt(x.var() + np.float32(1e-7))  # NES: was `+ 1e-7` (Codon: no float32 + float)
    return normed.astype(np.float32).tobytes()
