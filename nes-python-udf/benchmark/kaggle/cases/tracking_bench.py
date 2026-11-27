# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: generated/tracking_diff_inputs.jsonl
# codon-fuzz-row-timeout: 1800
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
# Timing of the port of steps 3-5 on the recording of tracking_diff.py, in Codon and CPython: three rounds, per round the
# seconds of steps 3-5 and of the registration (the results differ by design; the timings are the output).
import kaggle_frames


def f(recording):
    return kaggle_frames.time_recording(recording, "Endzone", 3)
