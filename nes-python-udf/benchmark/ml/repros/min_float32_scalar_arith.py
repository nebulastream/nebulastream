# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["x"]]
# A numpy float32 scalar (the reduction of a float32 array, e.g. arr.max()) with a Python float: Codon rejects
# `arr.max() - 8.0` at compile time with "unsupported operand type(s) for -: 'float32' and 'float'". In CPython,
# numpy 2 gives a float32 scalar (NEP 50: a Python float does not widen a float32 scalar).
# WhisperFeatureExtractor._np_extract_fbank_features does `np.maximum(log_spec, log_spec.max() - 8.0)` on the float32
# log-mel spectrogram (cases/chain_whisper/port_pre.py works around it with float(log_spec.max()) - 8.0).
# CPython: -6.0
import numpy as np


def f(text):
    arr = np.array([1.0, 2.0], dtype=np.float32)
    return str(arr.max() - 8.0)
