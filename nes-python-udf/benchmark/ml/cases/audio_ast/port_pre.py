# codon-fuzz: entry=pre args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-5 atol=1e-5
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=MIT/ast-finetuned-audioset-10-10-0.4593 level=port stage=pre
# ASTFeatureExtractor without transformers: its numpy path (torchaudio not installed) with transformers' audio_utils
# copied verbatim (lib/hf_audio_utils.py), and the calls, padding and normalization of
# models/audio_spectrogram_transformer/feature_extraction_audio_spectrogram_transformer.py (transformers 5.24.1) with
# the values of the model's preprocessor_config.json.
import base64

import numpy as np

from hf_audio_utils import mel_filter_bank, spectrogram, window_function

SAMPLING_RATE = 16000
NUM_MEL_BINS = 128
MAX_LENGTH = 1024
MEAN = -4.2677393
STD = 4.5689974

mel_filters = mel_filter_bank(
    num_frequency_bins=257,
    num_mel_filters=NUM_MEL_BINS,
    min_frequency=20,
    max_frequency=SAMPLING_RATE // 2,
    sampling_rate=SAMPLING_RATE,
    norm=None,
    mel_scale="kaldi",
    triangularize_in_mel_space=True,
)
window = window_function(400, "hann", periodic=False)


def pre(sample_rate, data):
    if sample_rate != SAMPLING_RATE:
        raise ValueError(f"The model was trained using a sampling rate of {SAMPLING_RATE}, not {sample_rate}.")
    waveform = np.frombuffer(base64.b64decode(data), dtype=np.float32)
    fbank = spectrogram(
        waveform,
        window,
        frame_length=400,
        hop_length=160,
        fft_length=512,
        power=2.0,
        center=False,
        preemphasis=0.97,
        mel_filters=mel_filters,
        log_mel="log",
        mel_floor=1.192092955078125e-07,
        remove_dc_offset=True,
    ).T
    # pad with zeros or truncate to MAX_LENGTH frames
    padded = np.zeros((MAX_LENGTH, NUM_MEL_BINS), dtype=np.float32)
    n_frames = min(fbank.shape[0], MAX_LENGTH)
    padded[:n_frames] = fbank[:n_frames]
    normalized = (padded - MEAN) / (STD * 2)
    return normalized.astype(np.float32).tobytes()
