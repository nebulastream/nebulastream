# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: generated/window_replay_inputs.jsonl
# codon-fuzz-row-timeout: 600
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
# As window_replay.py, but returns per frame the labels before the reassignment and the registration's rotation, to find
# the first frame where concurrent calls diverge.
import numpy as np

import kaggle_tracking as kt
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
    state = kt.VideoState("Sideline")
    state.start_frame = frames[0]
    lines = []
    for r in range(len(frames)):
        h = kaggle_m4._f32(columns[0][r]).reshape(-1, 7)
        n = h.shape[0]
        players, xy = kaggle_m4._tracking(columns[4][r])
        hs = kt.Helmets(h[:, 0].copy(), h[:, 1].copy(), h[:, 2].copy(), h[:, 3].copy(), h[:, 4].copy(), h[:, 5].copy(),
                        h[:, 6].copy(), kaggle_m4._f32(columns[1][r]).reshape(n, 2), kaggle_m4._f32(columns[3][r]).reshape(n, 128),
                        np.zeros(n))
        try:
            state.add_frame(frames[r], hs, kaggle_m4._f32(columns[2][r]).reshape(n, n), players, xy)
        except ValueError as error:
            lines.append(f"{frames[r]} ERROR {error}")
            break
        angles = state.params.hist_rot_angles
        last = angles[len(angles) - 1] if len(angles) > 0 else 0.0
        lines.append(f"{frames[r]} rot {last:.9g} rng {state.rng.state} " + " ".join(state.pre_reassign[frames[r]]))
    return "\n".join(lines)
