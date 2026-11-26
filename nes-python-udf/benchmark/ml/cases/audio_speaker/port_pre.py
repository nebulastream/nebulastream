# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# ml-case: model=microsoft/wavlm-base-plus-sv level=port stage=pre
# Wav2Vec2FeatureExtractor without transformers (feature_extraction_wav2vec2.py, transformers 5.24.1) for the config of
# microsoft/wavlm-base-plus-sv (do_normalize=false) and one clip: no padding (the model's sequence length is dynamic), so
# input_values are the samples and the attention mask is all ones.
import base64

import numpy as np

SAMPLING_RATE = 16000


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    return np.frombuffer(base64.b64decode(data), dtype=np.float32).tobytes()


def mask(input_values):
    """The attention mask of unpadded input_values: one 1 per sample."""
    return np.ones(len(input_values) // 4, dtype=np.int64).tobytes()
