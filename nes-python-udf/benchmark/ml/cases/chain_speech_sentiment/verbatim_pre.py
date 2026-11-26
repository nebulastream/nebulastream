# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-4 atol=1e-5
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/wav2vec2-base-960h level=verbatim stage=pre
# Chain stage 1 of 3 (before model A): the same code as cases/audio_wav2vec2/verbatim_pre.py, on its 16 kHz inputs.
# Source: model card (https://huggingface.co/facebook/wav2vec2-base-960h), "Usage":
#   processor = Wav2Vec2Processor.from_pretrained("facebook/wav2vec2-base-960h")
#   input_values = processor(ds[0]["audio"]["array"], return_tensors="pt", padding="longest").input_values
# The feature extractor (do_normalize=true, return_attention_mask=false) normalizes the padded samples to zero mean and
# unit variance.
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]; NES needs a fixed shape, so the samples
# are padded or cut to 5 s (padding="max_length", max_length=80000, truncation=True instead of padding="longest"); the
# result is the [1, 80000] tensor as float32 bytes.
import base64

import numpy as np
from transformers import Wav2Vec2Processor

processor = Wav2Vec2Processor.from_pretrained("facebook/wav2vec2-base-960h")

MAX_LENGTH = 5 * 16000  # Wrapper


def pre(sample_rate, data):
    audio = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    input_values = processor(audio, sampling_rate=sample_rate, return_tensors="np", padding="max_length",
                             max_length=MAX_LENGTH, truncation=True).input_values  # Wrapper: fixed length
    return input_values.astype(np.float32).tobytes()  # Wrapper
