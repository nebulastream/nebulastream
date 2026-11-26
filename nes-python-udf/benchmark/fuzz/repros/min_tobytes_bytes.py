# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[{"b64": "ZQAAAAAAAACOBQAAAAAAAA=="}], [{"b64": ""}], [{"b64": "/////w=="}]]
# ndarray.tobytes() returns bytes, as in numpy: len() counts bytes (Codon returned a str, and len() counted UTF-8 code
# points), indexing gives ints, and b'' literals compare equal. np.frombuffer reads bytes, bytearray and the bytes of a
# str. bytes and bytearray are builtins of the Codon stdlib, so stdlib numpy can return them.
import numpy as np


def f(data):
    values = np.frombuffer(data, dtype=np.int32)
    raw = values.tobytes()
    parts = [type(raw).__name__, str(len(raw)), str(raw == data), str(list(raw[:4]))]
    again = np.frombuffer(bytearray(raw), dtype=np.int32)
    parts.append(str([int(v) for v in again]))  # not tolist(): Codon keeps Int[32] elements (a separate gap)
    ids = np.array([101, 1422], dtype=np.int64).tobytes()
    parts.append(str(len(ids)) + " " + str(ids[8]) + " " + str(ids[:2] == b"e\x00"))
    parts.append(str(np.frombuffer(ids, dtype=np.int64).tolist()))
    return " | ".join(parts)
