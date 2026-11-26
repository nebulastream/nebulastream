# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/wavlm-base-plus-sv level=verbatim stage=pre
# Source: model card (https://huggingface.co/microsoft/wavlm-base-plus-sv), "Speaker Verification":
#   feature_extractor = Wav2Vec2FeatureExtractor.from_pretrained('microsoft/wavlm-base-plus-sv')
#   inputs = feature_extractor(audio, padding=True, return_tensors="pt")
# The feature extractor has do_normalize=false: it only pads (zeros, right side) and makes the attention mask. For one
# clip, padding=True pads nothing.
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]. The model inputs are two tensors with a
# dynamic sequence length: pre() gives input_values [1, samples] as float32 bytes, mask() gives attention_mask
# [1, samples] as int64 bytes (from input_values, the samples).
import base64

import numpy as np
from transformers import Wav2Vec2FeatureExtractor

feature_extractor = Wav2Vec2FeatureExtractor.from_pretrained('microsoft/wavlm-base-plus-sv')

SAMPLING_RATE = 16000  # Wrapper: mask() gets the samples, not the sample rate (pre() checked it)


def pre(sample_rate, data):
    audio = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    inputs = feature_extractor(audio, sampling_rate=sample_rate, padding=True, return_tensors="pt")
    return inputs["input_values"].numpy().astype(np.float32).tobytes()  # Wrapper


def mask(input_values):
    audio = np.frombuffer(input_values, dtype=np.float32)  # Wrapper
    inputs = feature_extractor(audio, sampling_rate=SAMPLING_RATE, padding=True, return_tensors="pt")
    return inputs["attention_mask"].numpy().astype(np.int64).tobytes()  # Wrapper
