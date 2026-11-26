# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/wavlm-base-plus-sv level=verbatim stage=pre
# Source: model card (https://huggingface.co/microsoft/wavlm-base-plus-sv), "Speaker Verification":
#   feature_extractor = Wav2Vec2FeatureExtractor.from_pretrained('microsoft/wavlm-base-plus-sv')
#   inputs = feature_extractor(audio, padding=True, return_tensors="pt")
# The feature extractor has do_normalize=false: it only pads (zeros, right side) and makes the attention mask.
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]; NES needs a fixed shape, so the samples
# are padded or cut to 4 s (padding="max_length", max_length=64000, truncation=True instead of padding=True). The model
# input is only input_values: the attention mask is dropped (see NOTES.md). The result is the [1, 64000] tensor as
# float32 bytes.
import base64

import numpy as np
from transformers import Wav2Vec2FeatureExtractor

feature_extractor = Wav2Vec2FeatureExtractor.from_pretrained('microsoft/wavlm-base-plus-sv')

MAX_LENGTH = 4 * 16000  # Wrapper


def pre(sample_rate, data):
    audio = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    inputs = feature_extractor(audio, sampling_rate=sample_rate, padding="max_length", max_length=MAX_LENGTH,
                               truncation=True, return_tensors="pt")  # Wrapper: fixed length
    return inputs["input_values"].numpy().astype(np.float32).tobytes()  # Wrapper
