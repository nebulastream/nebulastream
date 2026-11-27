# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: generated/tracking_diff_inputs.jsonl
# codon-fuzz-row-timeout: 600
# Milestone M3: the port of steps 3-5 (udfs/kaggle_tracking.py) in Codon against CPython, on the recording of one
# training video (record_m3.py; convert_m3_record.py writes the .bin): the labels of every frame and the submission rows.
# The inputs file holds the .bin as base64, one row: make_tracking_diff_inputs.py writes it.
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
import kaggle_frames


def f(recording):
    return kaggle_frames.run_recording(recording, "Endzone")
