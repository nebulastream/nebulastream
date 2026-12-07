# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Writes nes-systests/function/image/Image.test with expected values computed independently (numpy + pong.py).

Run from the repository root: `uv run --no-project --with numpy --with av python demo/pong/systests/gen_image.py`.
"""
import base64, struct, sys
from pathlib import Path
import numpy as np
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # demo/
from pong.game import SEVEN_SEGMENT, read_seven_segment, segment_rects
from pong.spe.nes import NesQueries
from pong.streams import BAND_COLOR, DIGIT_COLOR, DIGIT_H, DIGIT_T, DIGIT_W

def header(w, h, ox, oy, fmt):
    return b"NIMG" + struct.pack("<IIiiB3x", w, h, ox, oy, fmt)

def b64(b): return base64.b64encode(bytes(b)).decode()

rows = []  # (id, width, height, format, base64)
# 1: gray8 gradient 4x3, pixel = x + 10y
grad = np.array([[x + 10 * y for x in range(4)] for y in range(3)], np.uint8)
rows.append((1, 4, 3, 3, b64(grad.tobytes())))
# 2: bgr24 2x1: yellow, blue
bgr = np.array([[[0, 255, 255], [255, 0, 0]]], np.uint8)
rows.append((2, 2, 1, 1, b64(bgr.tobytes())))
# 3: gray8 mask 8x6: a 3x3 square at (1,1)-(3,3), a 2x2 square at (5,3)-(6,4), a speckle at (7,0)
mask = np.zeros((6, 8), np.uint8); mask[1:4, 1:4] = 255; mask[3:5, 5:7] = 255; mask[0, 7] = 255
rows.append((3, 8, 6, 3, b64(mask.tobytes())))
# 4: bgr24 40x28 seven-segment display showing 42 (gray digits on the band color), the Pong score geometry
disp = np.zeros((28, 40, 3), np.uint8); disp[:] = BAND_COLOR
segs = segment_rects(DIGIT_W, DIGIT_H, DIGIT_T)
for i, d in enumerate((4, 2)):
    x0 = i * (DIGIT_W + DIGIT_T)
    for s in SEVEN_SEGMENT[d]:
        a, b, c, e = segs[s]
        disp[b:e, x0 + a:x0 + c] = DIGIT_COLOR
rows.append((4, 40, 28, 1, b64(disp.tobytes())))
threshold = NesQueries.score_threshold()
assert read_seven_segment(disp, (0, 0, 40, 28), 2, threshold) == 42

def img(i):
    r = rows[i - 1]
    return header(r[1], r[2], 0, 0, r[3]) + base64.b64decode(r[4])

# expected values
crop = header(2, 2, 1, 1, 3) + bytes([11, 12, 21, 22])
crop2 = header(1, 1, 2, 2, 3) + bytes([22])
hsv = header(2, 1, 0, 0, 2) + bytes([30, 255, 255, 120, 255, 255])
inr = header(2, 1, 0, 0, 3) + bytes([255, 0])
def pack(found, cx, cy, area):
    return (1 | (round(cx * 4) << 1) | (round(cy * 4) << 17) | (area << 33)) if found else 0
blob_all = pack(1, 2, 2, 9)          # the 3x3 square
blob_small = pack(1, 5.5, 3.5, 4)    # max area 5: the 2x2 square
blob_crop = pack(1, 5.5, 3.5, 4)     # crop (4,2)-(8,6) keeps original coordinates
opened_speckles = 0                  # after MORPH_OPEN(3) the speckle and the 2x2 square are gone: min area 1, max 1 finds nothing

out = []
w = out.append
w("# name: function/image/Image.test")
w("# description: The IMAGE_* functions on small inline images (built with FROM_BASE64); expected values from numpy")
w("# groups: [Function, FunctionImage]")
w("")
w("CREATE LOGICAL SOURCE images(id INT32 NOT NULL, width INT32 NOT NULL, height INT32 NOT NULL, fmt INT32 NOT NULL, pixels VARSIZED NOT NULL);")
w("CREATE PHYSICAL SOURCE FOR images TYPE File;")
w("ATTACH INLINE")
for r in rows:
    w(",".join(map(str, r)))
w("")
w("CREATE SINK sizes(id INT32 NOT NULL, n UINT64 NOT NULL, wrong UINT64 NOT NULL) TYPE File;")
w("")
w("# IMAGE_FROM_RAW adds a 24-byte header; a size that does not match width x height x channels gives an empty image")
w("SELECT id, OCTET_LENGTH(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt)) AS n,")
w("       OCTET_LENGTH(IMAGE_FROM_RAW(FROM_BASE64(pixels), width + 1, height, fmt)) AS wrong")
w("FROM images INTO sizes;")
w("----")
for r in rows:
    ch = 1 if r[3] == 3 else 3
    w(f"{r[0]},{24 + r[1] * r[2] * ch},24")
w("")
w("CREATE SINK bytes(id INT32 NOT NULL, b VARSIZED NOT NULL) TYPE File;")
w("")
w("# IMAGE_CROP keeps original-image coordinates: a crop of a crop uses them, and the rectangle is clamped")
w("SELECT id, TO_BASE64(IMAGE_CROP(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 1, 1, 3, 3)) AS b FROM images WHERE id = 1 INTO bytes;")
w("----")
w(f"1,{b64(crop)}")
w("")
w("SELECT id, TO_BASE64(IMAGE_CROP(IMAGE_CROP(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 1, 1, 3, 3), 2, 2, 100, 100)) AS b")
w("FROM images WHERE id = 1 INTO bytes;")
w("----")
w(f"1,{b64(crop2)}")
w("")
w("# IMAGE_BGR2HSV uses OpenCV ranges (H 0-180); IMAGE_IN_RANGE gives a gray8 mask")
w("SELECT id, TO_BASE64(IMAGE_BGR2HSV(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt))) AS b FROM images WHERE id = 2 INTO bytes;")
w("----")
w(f"2,{b64(hsv)}")
w("")
w("SELECT id, TO_BASE64(IMAGE_IN_RANGE(IMAGE_BGR2HSV(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt)), 20, 100, 100, 40, 255, 255)) AS b")
w("FROM images WHERE id = 2 INTO bytes;")
w("----")
w(f"2,{b64(inr)}")
w("")
w("# Operations on the wrong format give an empty image: IMAGE_BGR2HSV needs bgr24")
w("SELECT id, TO_BASE64(IMAGE_BGR2HSV(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt))) AS b FROM images WHERE id = 1 INTO bytes;")
w("----")
w(f"1,{b64(header(0, 0, 0, 0, 3))}")
w("")
w("CREATE SINK blobs(id INT32 NOT NULL, all_blobs UINT64 NOT NULL, small UINT64 NOT NULL, cropped UINT64 NOT NULL, opened UINT64 NOT NULL, opened_big UINT64 NOT NULL) TYPE File;")
w("")
w("# IMAGE_LARGEST_BLOB: the largest 8-connected component within the area bounds, packed (bit 0 found, cx * 4, cy * 4, area)")
w("SELECT id,")
w("       IMAGE_LARGEST_BLOB(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 1, 100) AS all_blobs,")
w("       IMAGE_LARGEST_BLOB(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 2, 5) AS small,")
w("       IMAGE_LARGEST_BLOB(IMAGE_CROP(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 4, 2, 8, 6), 2, 100) AS cropped,")
w("       IMAGE_LARGEST_BLOB(IMAGE_MORPH_OPEN(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 3), 1, 5) AS opened,")
w("       IMAGE_LARGEST_BLOB(IMAGE_MORPH_OPEN(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 3), 1, 100) AS opened_big")
w("FROM images WHERE id = 3 INTO blobs;")
w("----")
w(f"3,{blob_all},{blob_small},{blob_crop},{opened_speckles},{blob_all}")
w("")
w("CREATE SINK unpacked(id INT32 NOT NULL, found UINT64 NOT NULL, cx FLOAT64 NOT NULL, cy FLOAT64 NOT NULL, area UINT64 NOT NULL) TYPE File;")
w("")
w("SELECT id, BITS(blob, 0, 1) AS found, BITS(blob, 1, 16) / 4.0 AS cx, BITS(blob, 17, 16) / 4.0 AS cy, BITS(blob, 33, 24) AS area")
w("FROM (SELECT id, IMAGE_LARGEST_BLOB(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 2, 5) AS blob FROM images WHERE id = 3)")
w("INTO unpacked;")
w("----")
w("3,1,5.5,3.5,4")
w("")
w("CREATE SINK readings(id INT32 NOT NULL, whole INT64 NOT NULL, first INT64 NOT NULL, second INT64 NOT NULL, shifted INT64 NOT NULL, outside INT64 NOT NULL) TYPE File;")
w("")
w("# IMAGE_READ_7SEG: two digits in the whole display; one digit per half; a misaligned rectangle reads no digit (-1);")
w("# a rectangle outside the image is -1")
w("SELECT id,")
w(f"       IMAGE_READ_7SEG(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 0, 0, 40, 28, 2, {threshold}) AS whole,")
w(f"       IMAGE_READ_7SEG(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 0, 0, 18, 28, 1, {threshold}) AS first,")
w(f"       IMAGE_READ_7SEG(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 22, 0, 40, 28, 1, {threshold}) AS second,")
w(f"       IMAGE_READ_7SEG(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 9, 0, 27, 28, 1, {threshold}) AS shifted,")
w(f"       IMAGE_READ_7SEG(IMAGE_FROM_RAW(FROM_BASE64(pixels), width, height, fmt), 0, 0, 41, 28, 2, {threshold}) AS outside")
w("FROM images WHERE id = 4 INTO readings;")
w("----")
first = read_seven_segment(disp, (0, 0, 18, 28), 1, threshold)
second = read_seven_segment(disp, (22, 0, 40, 28), 1, threshold)
shifted = read_seven_segment(disp, (9, 0, 27, 28), 1, threshold)
w(f"4,42,{first},{second},{shifted},-1")
target = Path(__file__).resolve().parents[3] / "nes-systests/function/image/Image.test"
target.parent.mkdir(parents=True, exist_ok=True)
target.write_text("\n".join(out) + "\n")
print("wrote", target, "first/second/shifted", first, second, shifted)
