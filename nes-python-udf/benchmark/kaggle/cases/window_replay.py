# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: generated/window_replay_inputs.jsonl
# codon-fuzz-row-timeout: 600
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
# Steps 3-5 (kaggle_m4.run_video) on one window of frames, in Codon and CPython. The input packs per frame: fno, then the
# five inputs of assign_video (helmets, location, simmat, teamvec, packed tracking), each as int32 length and bytes
# (cases/make_window_replay_inputs.py). The output is the number of rows, or the error.
import numpy as np

import kaggle_m4


def f(data):
    raw = np.frombuffer(data, dtype=np.uint8)
    offset = 0
    frames = []
    columns = [[], [], [], [], []]
    while offset < len(raw):
        fno = int(np.frombuffer(raw[offset:offset + 4].tobytes(), dtype=np.int32)[0])
        offset += 4
        frames.append(fno)
        for c in range(5):
            length = int(np.frombuffer(raw[offset:offset + 4].tobytes(), dtype=np.int32)[0])
            offset += 4
            columns[c].append(raw[offset:offset + length].tobytes())
            offset += length
    try:
        rows = kaggle_m4.run_video("Sideline", frames, columns[0], columns[1], columns[2], columns[3], columns[4])
        return f"{len(rows)} rows"
    except ValueError as error:
        return f"ValueError: {error}"
