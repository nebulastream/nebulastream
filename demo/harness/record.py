# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The run directory that a live run writes and eval and replay read."""

from __future__ import annotations

import contextlib
import json
import threading
from pathlib import Path
from typing import Any, Sequence


from harness.video import EncodedFrame, NutWriter, VideoEncoder, pngv_pack


class Recorder:
    """Writes a run directory (plan §5.9): meta.json, video.pngv, video.nut, truth.jsonl, nes.jsonl."""

    def __init__(self, run_dir: Path, meta: dict[str, Any], encoder: VideoEncoder):
        run_dir.mkdir(parents=True, exist_ok=True)
        self.dir = run_dir
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
        self.codec = meta["codec"]
        self.pngv = open(run_dir / "video.pngv", "wb")
        self.nut_file = open(run_dir / "video.nut", "wb")
        g = meta["geometry"]
        self.nut = NutWriter(self.nut_file, self.codec, g["width"], g["height"], meta["fps"], encoder.pix_fmt)
        self.truth_file = open(run_dir / "truth.jsonl", "w")
        self.nes_file = open(run_dir / "nes.jsonl", "w")
        self.lock = threading.Lock()

    def video(self, ef: EncodedFrame) -> None:
        self.pngv.write(pngv_pack(ef, self.codec))
        self.nut.write(ef)

    def truth(self, rec: dict[str, Any], events: Sequence[dict[str, Any]]) -> None:
        self.truth_file.write(json.dumps({"kind": "state", **rec}, separators=(",", ":")) + "\n")
        for ev in events:
            self.truth_file.write(json.dumps(ev, separators=(",", ":")) + "\n")

    def nes(self, stream: str, port: int, rec: dict[str, Any], recv_ts_us: int, recv_frame: int) -> None:
        line = json.dumps({"stream": stream, "port": port, "recv_ts_us": recv_ts_us, "recv_frame": recv_frame, "rec": rec}, separators=(",", ":"))
        with self.lock:
            self.nes_file.write(line + "\n")

    def close(self) -> None:
        self.nut.close()
        for f in (self.pngv, self.nut_file, self.truth_file, self.nes_file):
            with contextlib.suppress(Exception):
                f.close()
