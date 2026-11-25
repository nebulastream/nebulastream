# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-5 atol=1e-5
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=MIT/ast-finetuned-audioset-10-10-0.4593 level=verbatim stage=pre
# Source: transformers docs, ASTForAudioClassification example
#   (https://huggingface.co/docs/transformers/model_doc/audio-spectrogram-transformer#transformers.ASTForAudioClassification):
#   feature_extractor = AutoFeatureExtractor.from_pretrained("MIT/ast-finetuned-audioset-10-10-0.4593")
#   inputs = feature_extractor(dataset[0]["audio"]["array"], sampling_rate=sampling_rate, return_tensors="pt")
# Without torchaudio (as in env.sh), ASTFeatureExtractor computes the Kaldi-style log-mel filter bank with the numpy
# transformers.audio_utils (no dither: deterministic), pads or cuts it to 1024 frames and normalizes it.
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]; the result is the [1, 1024, 128] tensor
# as float32 bytes.
import base64

import numpy as np
from transformers import AutoFeatureExtractor

feature_extractor = AutoFeatureExtractor.from_pretrained("MIT/ast-finetuned-audioset-10-10-0.4593")


def pre(sample_rate, data):
    waveform = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    inputs = feature_extractor(waveform, sampling_rate=sample_rate, return_tensors="np")
    return inputs["input_values"].astype(np.float32).tobytes()  # Wrapper
