# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-4 atol=1e-4
# ml-case: model=openai/whisper-tiny level=verbatim stage=pre
# Source: model card (https://huggingface.co/openai/whisper-tiny), "English to English":
#   processor = WhisperProcessor.from_pretrained("openai/whisper-tiny")
#   input_features = processor(sample["array"], sampling_rate=sample["sampling_rate"], return_tensors="pt").input_features
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]; the result is the log-mel features
# [1, 80, 3000] as float32 bytes.
import base64

import numpy as np
from transformers import WhisperProcessor

processor = WhisperProcessor.from_pretrained("openai/whisper-tiny")


def pre(sample_rate, data):
    array = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    input_features = processor(array, sampling_rate=sample_rate, return_tensors="pt").input_features
    return input_features.numpy().astype(np.float32).tobytes()  # Wrapper
