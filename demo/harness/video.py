# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Video: encoding frames (MJPEG, H.264), the NUT stream that an engine reads, and PNGV, the recorded frames."""

from __future__ import annotations

import contextlib
import fractions
import struct
from dataclasses import dataclass
from typing import Any, Iterator

import numpy as np



PNGV_HEADER = struct.Struct("<4sBBBBQq")
PNGV_CODECS = {"mjpeg": 1, "libx264": 2}


@dataclass
class EncodedFrame:
    frame: int
    ts_us: int
    keyframe: bool
    payload: bytes


def mjpeg_qscale(quality: int) -> int:
    """Maps a JPEG quality (1-100, as in libjpeg) to ffmpeg's MJPEG quantizer scale (2-31), approximately."""
    return min(max(round((100 - quality) / 3), 2), 31)


class VideoEncoder:
    """Encodes BGR frames with PyAV. pts = frame id, time base 1/fps, exactly one packet per frame.

    mjpeg    every frame is a keyframe, so a stream can start at any frame; yuvj444p avoids chroma smearing.
    libx264  zerolatency, no B-frames, a keyframe every second, SPS/PPS repeated before every IDR.
    """

    def __init__(self, codec: str, width: int, height: int, fps: int, quality: int = 85):
        import av

        self.codec = codec
        self.fps = fps
        self.time_base = fractions.Fraction(1, fps)
        ctx = av.CodecContext.create(codec, "w")
        ctx.width, ctx.height, ctx.time_base = width, height, self.time_base
        if codec == "mjpeg":
            ctx.pix_fmt = "yuvj444p"
            ctx.qmin = ctx.qmax = mjpeg_qscale(quality)
        elif codec == "libx264":
            ctx.pix_fmt = "yuv420p"
            ctx.gop_size = fps
            ctx.max_b_frames = 0
            ctx.options = {"preset": "veryfast", "tune": "zerolatency", "x264-params": "repeat-headers=1"}
        else:
            raise ValueError(f"unsupported codec {codec}")
        ctx.open()
        self.ctx = ctx
        self.pix_fmt = ctx.pix_fmt

    def encode(self, img: np.ndarray, frame_id: int, ts_us: int) -> list[EncodedFrame]:
        import av

        vf = av.VideoFrame.from_ndarray(img, format="bgr24").reformat(format=self.pix_fmt)
        vf.pts = frame_id
        vf.time_base = self.time_base
        out = []
        for pkt in self.ctx.encode(vf):
            out.append(EncodedFrame(int(pkt.pts) if pkt.pts is not None else frame_id, ts_us, bool(pkt.is_keyframe), bytes(pkt)))
        if len(out) != 1:
            raise RuntimeError(f"{self.codec} produced {len(out)} packets for frame {frame_id}; expected exactly one")
        return out


def add_nut_video_stream(
    container: Any, codec_name: str, width: int, height: int, pix_fmt: str, time_base: fractions.Fraction
) -> Any:
    """Adds the video stream (codec_name "mjpeg" or "h264") of already encoded frames to a NUT container."""
    stream = container.add_stream(codec_name)
    stream.width, stream.height, stream.pix_fmt = width, height, pix_fmt
    stream.time_base = time_base
    # PyAV opens an encoder for the stream, and the NUT header takes its decode delay from that encoder.
    # With libx264's default B-frames, the header would declare a delay of 2 frames, although no frame is reordered.
    # The H.264 decoder in NES then holds back 2 frames (2 frames more latency, live),
    # and a re-muxer that takes the DTS from the demuxer shifts every PTS (replay).
    stream.codec_context.max_b_frames = 0
    return stream


class NutWriter:
    """Muxes encoded frames into a NUT stream on a file object (a socket or a file). pts = dts = frame id.

    NUT stores the stream with a finer time base than 1/fps (at least 1/48000; 1/61440 at 30 fps), but timestamps
    stay exact: the NES Video source rescales them back to frames with PTS_TIME_BASE "1/<fps>".
    """

    def __init__(self, fileobj: Any, codec: str, width: int, height: int, fps: int, pix_fmt: str):
        import av

        self.fileobj = fileobj
        self.time_base = fractions.Fraction(1, fps)
        self.container = av.open(fileobj, "w", format="nut", options={"flush_packets": "1"})
        stream_codec = "mjpeg" if codec == "mjpeg" else "h264"
        self.stream = add_nut_video_stream(self.container, stream_codec, width, height, pix_fmt, self.time_base)
        self.started = False

    def write(self, ef: EncodedFrame) -> bool:
        """Writes one frame; returns False while waiting for the first keyframe."""
        import av

        if not self.started and not ef.keyframe:
            return False
        self.started = True
        pkt = av.Packet(ef.payload)
        pkt.stream = self.stream
        pkt.time_base = self.time_base
        pkt.pts = pkt.dts = ef.frame
        pkt.is_keyframe = ef.keyframe
        self.container.mux(pkt)
        with contextlib.suppress(Exception):
            self.fileobj.flush()
        return True

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.container.close()
        with contextlib.suppress(Exception):
            self.fileobj.flush()


def pngv_pack(ef: EncodedFrame, codec: str) -> bytes:
    """One PNGV record (plan §4.3b): u32 length of header + payload, then the header and the payload."""
    header = PNGV_HEADER.pack(b"PNGV", 1, PNGV_CODECS[codec], 1 if ef.keyframe else 0, 0, ef.frame, ef.ts_us)
    return struct.pack("<I", len(header) + len(ef.payload)) + header + ef.payload


def pngv_iter(data: bytes | Any) -> Iterator[tuple[int, int, int, bool, bytes]]:
    """Yields (codec, frame, ts_us, keyframe, payload) from PNGV bytes or a binary file object."""
    stream = io_bytes(data)
    while True:
        prefix = stream.read(4)
        if len(prefix) < 4:
            return
        (length,) = struct.unpack("<I", prefix)
        body = stream.read(length)
        if len(body) < length:
            raise ValueError("truncated PNGV record")
        magic, version, codec, flags, _, frame, ts_us = PNGV_HEADER.unpack_from(body)
        if magic != b"PNGV" or version != 1:
            raise ValueError(f"not a PNGV v1 record: {magic!r} v{version}")
        yield codec, frame, ts_us, bool(flags & 1), body[PNGV_HEADER.size:]


def io_bytes(data: bytes | Any) -> Any:
    import io

    return io.BytesIO(data) if isinstance(data, (bytes, bytearray)) else data


def decode_frame(payload: bytes, codec: str = "mjpeg") -> np.ndarray:
    """Decodes one MJPEG frame to BGR (tests and golden frames)."""
    import av

    ctx = av.CodecContext.create("mjpeg" if codec == "mjpeg" else "h264", "r")
    frames = ctx.decode(av.Packet(payload))
    return frames[0].to_ndarray(format="bgr24")
