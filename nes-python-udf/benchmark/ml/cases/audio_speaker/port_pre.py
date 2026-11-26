# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# ml-case: model=microsoft/wavlm-base-plus-sv level=port stage=pre
# Wav2Vec2FeatureExtractor without transformers (feature_extraction_wav2vec2.py, transformers 5.24.1) for the config of
# microsoft/wavlm-base-plus-sv (do_normalize=false, padding_value=0.0, padding_side="right"): cut to 4 s or pad with
# zeros on the right, as the verbatim level does. The attention mask is not a model input (see NOTES.md).
import base64

import numpy as np

SAMPLING_RATE = 16000
MAX_LENGTH = 4 * SAMPLING_RATE


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    audio = np.frombuffer(base64.b64decode(data), dtype=np.float32)[:MAX_LENGTH]
    x = np.zeros(MAX_LENGTH, dtype=np.float32)
    x[: len(audio)] = audio
    return x.tobytes()
