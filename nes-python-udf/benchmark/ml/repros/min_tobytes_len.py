# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["x"]]
# len() of ndarray.tobytes() inside one UDF: Codon gives fewer than the number of bytes when some bytes are in 0x80..0xBF
# (UTF-8 continuation bytes): it counts UTF-8 characters, not bytes (len = number of bytes outside 0x80..0xBF). The bytes themselves are right: a UDF that returns them gives
# NES the full value, and a UDF that takes them as a BYTES argument gets the right len(). Found with the stock text
# exports (cases/text_ner/port_pre.py): mask(pre(text)) in one program gives a mask with too few ones, because
# mask() counts the int64 ids as len(input_ids) // 8. In NES, pre and mask are separate UDFs, so the cases are not hit.
# CPython: 16 2 16 2. Fixed in the Codon fork (587c7dd): bytes is a stdlib builtin and tobytes() returns it.
import numpy as np


def f(text):
    ids = np.array([101, 1422], dtype=np.int64).tobytes()  # 65 00 .. 8e 05 00 ..: 0x8E is a continuation byte
    ascii_ids = np.array([101, 102], dtype=np.int64).tobytes()
    return " ".join([str(len(ids)), str(len(ids) // 8), str(len(ascii_ids)), str(len(ascii_ids) // 8)])
