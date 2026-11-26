# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-4 atol=1e-4
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=openai/whisper-tiny level=port stage=pre
# WhisperFeatureExtractor without transformers: its numpy path (_np_extract_fbank_features) with transformers'
# audio_utils copied verbatim (lib/hf_audio_utils.py), and the padding of __call__ (zeros up to 30 s, truncation after
# 30 s) of models/whisper/feature_extraction_whisper.py (transformers 5.24.1) with the values of the model's
# preprocessor_config.json. With torch installed, transformers takes the torch.stft path: the two agree to about 1e-5.
import base64

import numpy as np

from hf_audio_utils import mel_filter_bank, spectrogram, window_function

SAMPLING_RATE = 16000
N_FFT = 400
HOP_LENGTH = 160
N_SAMPLES = 30 * SAMPLING_RATE

mel_filters = mel_filter_bank(
    num_frequency_bins=1 + N_FFT // 2,
    num_mel_filters=80,
    min_frequency=0.0,
    max_frequency=8000.0,
    sampling_rate=SAMPLING_RATE,
    norm="slaney",
    mel_scale="slaney",
)
window = window_function(N_FFT, "hann")


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    samples = np.frombuffer(base64.b64decode(data), dtype=np.float32)
    # pad with silence (zeros) or truncate to 30 s
    waveform = np.zeros(N_SAMPLES, dtype=np.float32)
    n = min(len(samples), N_SAMPLES)
    waveform[:n] = samples[:n]
    log_spec = spectrogram(
        waveform,
        window,
        frame_length=N_FFT,
        hop_length=HOP_LENGTH,
        power=2.0,
        mel_filters=mel_filters,
        log_mel="log10",
    )
    log_spec = log_spec[:, :-1]
    # NES: was `log_spec.max() - 8.0`: Codon has no float32 scalar - float (repros/min_float32_scalar_arith.py)
    log_spec = np.maximum(log_spec, float(log_spec.max()) - 8.0)
    log_spec = (log_spec + 4.0) / 4.0
    return log_spec.astype(np.float32).tobytes()
