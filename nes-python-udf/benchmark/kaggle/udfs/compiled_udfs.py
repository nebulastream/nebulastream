# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The scalar UDFs of the ensemble query for CPython, but running the code that Codon compiled from them: each function calls the same code
as the INLINE UDF, in this Python process, through libnes-python-udf-host.so (benchmark/runner/UdfHost.cpp) and ctypes. gen_m4_test.py with
M5_UDF_COMPILED=1 uses these entry points, to separate what compiling the UDFs gains from what inlining them gains.

A process loads a UDF at its first call, from the compile cache of NES. `python3 compiled_udfs.py` fills the cache.
NES_UDF_HOST is the path of the library (default: the relwithdebinfo build of this repository)."""

import ctypes
import os
import struct
import threading

_HERE = os.path.dirname(os.path.abspath(__file__))
_LIBRARY = os.environ.get("NES_UDF_HOST") or os.path.join(
    _HERE, "../../../../cmake-build-relwithdebinfo-libstdcxx-none/nes-python-udf/benchmark/runner/libnes-python-udf-host.so")
_FORMATS = {"INT64": "<q", "UINT64": "<Q", "FLOAT64": "<d"}


class _Value(ctypes.Structure):
    """PythonUdfAbiValue."""
    _fields_ = [("data", ctypes.c_void_p), ("size", ctypes.c_uint64), ("is_null", ctypes.c_uint8)]


_lock = threading.Lock()
_host = None


def _load_host():
    global _host
    if _host is None:
        # Global, because the plugins of Codon take the runtime functions of NES from the process.
        host = ctypes.CDLL(_LIBRARY, mode=ctypes.RTLD_GLOBAL)
        host.nes_udf_host_load.restype = ctypes.c_void_p
        host.nes_udf_host_load.argtypes = [ctypes.c_char_p] * 5 + [ctypes.c_size_t]
        host.nes_udf_host_call.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_size_t]
        _host = host
    return _host


class _Compiled:
    def __init__(self, entrypoint, arguments, returns):
        self.entrypoint, self.arguments, self.returns = entrypoint, arguments, returns
        self.handle = None

    def load(self):
        with _lock:
            if self.handle is None:
                error = ctypes.create_string_buffer(4096)
                self.handle = _load_host().nes_udf_host_load(self.entrypoint.encode(), _HERE.encode(), ",".join(self.arguments).encode(),
                                                             self.returns.encode(), error, len(error))
                if not self.handle:
                    raise RuntimeError(error.value.decode(errors="replace"))

    def __call__(self, *values):
        if self.handle is None:
            self.load()
        arguments = (_Value * len(values))()
        keep = []
        for slot, value, kind in zip(arguments, values, self.arguments):
            data = value.encode() if isinstance(value, str) else value if isinstance(value, bytes) else struct.pack(_FORMATS[kind], value)
            keep.append(data)
            slot.data = ctypes.cast(ctypes.c_char_p(data), ctypes.c_void_p).value
            slot.size = len(data)
        storage = ctypes.create_string_buffer(8)
        result = _Value(ctypes.addressof(storage), 8, 0)
        error = ctypes.create_string_buffer(4096)
        if _host.nes_udf_host_call(self.handle, arguments, ctypes.byref(result), error, len(error)) != 0:
            raise RuntimeError(error.value.decode(errors="replace"))
        if result.is_null:
            return None
        if self.returns == "VARSIZED":
            return ctypes.string_at(result.data, result.size) if result.size else b""
        return struct.unpack(_FORMATS[self.returns], storage.raw)[0]


iso_ms = _Compiled("kaggle_udfs.iso_ms", ["VARSIZED"], "UINT64")
frame_axis = _Compiled("kaggle_udfs.frame_axis", ["UINT64", "UINT64"], "UINT64")
player_key = _Compiled("kaggle_udfs.player_key", ["INT64", "VARSIZED"], "VARSIZED")
player_key_loop = _Compiled("kaggle_udfs.player_key_loop", ["INT64", "VARSIZED", "UINT64"], "VARSIZED")
stage2_hw = _Compiled("kaggle_detection.stage2_hw", ["BYTES", "BYTES"], "VARSIZED")
stage2_gh = _Compiled("kaggle_detection.stage2_gh", ["BYTES"], "VARSIZED")
stage2_gw = _Compiled("kaggle_detection.stage2_gw", ["BYTES"], "VARSIZED")
map_size = _Compiled("kaggle_detection.map_size", ["BYTES", "BYTES"], "VARSIZED")
helmets7 = _Compiled("kaggle_m4.helmets7", ["BYTES", "BYTES", "BYTES"], "VARSIZED")
mapper_boxes7 = _Compiled("kaggle_m4.mapper_boxes7", ["BYTES"], "VARSIZED")
assign_window = _Compiled("kaggle_m4.assign_window", ["BYTES"], "VARSIZED")
pack_one = _Compiled("kaggle_m4.pack_one", ["BYTES"], "VARSIZED")
pack_add = _Compiled("kaggle_m4.pack_add", ["BYTES", "BYTES"], "VARSIZED")

if __name__ == "__main__":
    import time

    for _name, _udf in [(n, u) for n, u in globals().items() if isinstance(u, _Compiled)]:
        _start = time.time()
        _udf.load()
        print(f"{_name}: loaded in {time.time() - _start:.1f} s", flush=True)
    assert iso_ms("2018-09-14T00:23:45.500Z") == 1536884625500, iso_ms("2018-09-14T00:23:45.500Z")
    assert player_key_loop(7, "H12", 3) == b"7:H12:3"
