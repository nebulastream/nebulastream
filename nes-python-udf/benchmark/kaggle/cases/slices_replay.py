# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: generated/window_replay_inputs.jsonl
# codon-fuzz-row-timeout: 600
# codon-fuzz-split: 1
# codon-fuzz-import-path: nes-python-udf/benchmark/kaggle/udfs
# codon-fuzz-field: 0 one slice gives the rows of assign_window
# codon-fuzz-field: 1 rows of one slice
# codon-fuzz-field: 2 rows of slices of 30 frames with 10 warm-up frames
"""E168: kaggle_slices (register_slice, combine_slices) in Codon against CPython, on the window of window_replay.py."""

import numpy as np

import kaggle_m4
import kaggle_slices as ks


def f(data):
    offset = 0
    frames = []
    columns = [[], [], [], [], []]
    while offset < len(data):
        frames.append(int(np.frombuffer(data[offset:offset + 4], dtype=np.int32)[0]))
        offset += 4
        for c in range(5):
            length = int(np.frombuffer(data[offset:offset + 4], dtype=np.int32)[0])
            offset += 4
            value = data[offset:offset + length]
            columns[c].append(value if c == 4 else kaggle_m4.pack_add(kaggle_m4.pack_one(value), value))
            offset += length
    count = len(frames)

    def window(begin, end):
        parts = ["Sideline".encode(), ks._ints(frames[begin:end])]
        for r in range(begin, end):
            for c in range(5):
                parts.append(columns[c][r])
        return ks._pack(parts)

    whole = window(0, count)
    reference = kaggle_m4.assign_window(whole)
    last = frames[count - 1] + 1
    one = ks.combine_slices(ks._pack([ks.register_slice(whole, frames[0] + ks.AXIS)]), frames[0] + ks.AXIS, last + ks.AXIS)
    slices = []
    for begin in range(0, count, 30):
        slices.append(ks.register_slice(window(max(0, begin - 10), min(count, begin + 30)), frames[begin] + ks.AXIS))
    return str(one == reference) + "\x1f" + one + "\x1f" + ks.combine_slices(ks._pack(slices), frames[0] + ks.AXIS, last + ks.AXIS)
