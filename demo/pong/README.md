# Pong × NebulaStream

A test bed for NebulaStream's video processing. `pong.py` plays Pong, renders every frame, and streams the frames as
video to NebulaStream. NebulaStream finds the ball and the paddles in the pixels, derives events (goals, paddle hits,
wall bounces), and can close the loop: as the referee it awards points, and as player 2 it moves the right paddle.
Because the script knows the true game state, it measures how well NebulaStream does (`eval`).

Everything on the NES side is general-purpose: image functions, bit unpacking, a video source, ASOF self-joins over
pipes. Pong exists in NES only as the SQL that the script sends (`spe/nes.py`).

The game and the engine meet only in the contract, `streams.py`: what the engine is told about a run (the scene and its
task) and the streams it reads and writes. `spe/nes.py` is NES's implementation of it, and `game.py` knows no engine.
Every run directory shows both sides: `run.json` holds what NES was told, `deployment.sql` what it ran (its sources,
sinks and queries, in NES SQL), `worker.log` its log. The parts that other workloads will share are in `../harness`,
the NES adapter in `../spes` (see `../README.md`).

```
pong.py ──NUT/MJPEG over TCP──► Video source
                                 └─ Q1a  IMAGE_* chain per object ─► pipe blobs
pong.py ──JSON over TCP──► TCP sources loc_ball, loc_p1, loc_p2 (only with --nes-locations)
                                    Q1b  BITS unpacking, ASOF JOIN loc_* ─► pipe feat ─► Q1c ──► features   :27100
                                    Q2   feat ASOF JOIN feat (×3)   ─► pipe hist
                                         ├─ Q2b goal / paddle_hit / wall_bounce   ──► events     :27101
                                         ├─ Q3  stats per 10 s (tumbling window)   ──► stats      :27102
                                         ├─ Q4  reaction times (ASOF JOIN hist)    ──► reaction   :27104
                                         ├─ Q5  referee: award_point               ──► cmd_award  :27200
                                         ├─ Q6  player 2: predicted intercept      ──► cmd_p2     :27201
                                         └─ Q7 score read (7-segment) | Q8 score count ──► score  :27103
```

## Requirements

- Docker (Docker Desktop or Colima; on Linux the SDK needs `host.docker.internal`, see below).
- [uv](https://docs.astral.sh/uv/). The script declares its dependencies inline (PEP 723): numpy, PyAV, pygame-ce and
  the `nebulastream` SDK from TestPyPI.
- A NES image with the Pong-relevant plugins (Video source, `IMAGE_*`, `BITS`, `REFLECT`, Pipe). The script uses the
  published `nebulastream/pong:0.1.0` for linux/arm64 and linux/amd64 (85 MB download; 289 MB on disk on arm64, 221 MB
  on amd64), and Docker pulls it on the first run. `--image` or `$NES_IMAGE` selects another image, such as one built
  locally (next section).

## Building the NES image

Only needed to change NES or to run on another architecture. There are two variants: the lite image, whose worker
compiles queries with nautilus' asmjit backend and needs no LLVM/MLIR, and the MLIR image (the published `0.1.0`).
They give the same results: `replay` of the same recording finds the same features, events and score, event for
event. Run a locally built image with `--image nebulastream/pong:lite-dev` (or `:dev` for MLIR).

1. A development image with ffmpeg (Video source) and OpenCV (image functions), on top of a regular development image.
   `<tag>` is that of main's dependencies, `<hash>-libcxx-none` with `<hash>` from `scripts/hash_dependencies.sh` on
   main (the branch changes `vcpkg/`, so its own hash has no published image). `ARCH` is `arm64` or `x64`. The local
   tag is deliberately outside the `nebulastream/` namespace, so that it cannot be pushed to CI's repositories:

   ```
   docker build -f docker/pong/DevelopmentPong.dockerfile \
       --build-arg DEV_IMAGE=nebulastream/nes-development:<tag> --build-arg ARCH=arm64 \
       -t nes-pong-development:local .
   ```

2. The lite image, `nebulastream/pong:lite-dev`:

   ```
   docker/pong/build-lite.sh
   ```

   The script derives a development image without vcpkg's nautilus package (`nes-pong-lite-development:local`),
   builds nautilus without its MLIR backend, configures NES with `-DNES_NAUTILUS_BACKEND=asmjit` against it, builds
   the worker and the CLI, and packages them like step 3. Its nautilus is newer than the one that NES's vcpkg port
   pins, whose asmjit backend miscompiles on arm64, and carries two more arm64 fixes (`docker/pong/nautilus-patches/`,
   nebulastream/nautilus#602); both go once the port has them. `docker/pong/build-lite.sh help` lists the steps and
   options. The arm64 image is 172 MB.

3. The MLIR image, `nebulastream/pong:dev`: in the development image of step 1, configure and build the worker and the
   CLI (any release-like build type; the demo was measured with `RelWithDebInfo`), then package them in the SDK's image
   layout (`docker/pong/Pong.dockerfile`: the two stripped binaries and their shared libraries on a scratch base, uid
   10000, entrypoint `nes-single-node-worker`):

   ```
   cmake -S . -B <build> -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DNES_ENABLE_INFERENCE=OFF -DENABLE_LARGE_TESTS=OFF
   cmake --build <build> --target nes-single-node-worker nes-cli
   mkdir -p ctx && cp <build>/nes-single-node-worker/nes-single-node-worker <build>/nes-frontend/apps/nes-cli ctx/
   docker build -f docker/pong/Pong.dockerfile --build-arg LIB_IMAGE=nes-pong-development:local \
       -t nebulastream/pong:dev ctx
   ```

   The arm64 image is 289 MB, the amd64 image 221 MB.

4. To publish (push access to the `nebulastream` Docker Hub organization), push the image under an architecture tag,
   point the version tag at every architecture pushed so far, and pin the version in `app.py` (`DEFAULT_IMAGE`):

   ```
   docker tag nebulastream/pong:lite-dev nebulastream/pong:<version>-<arch>
   docker push nebulastream/pong:<version>-<arch>
   docker buildx imagetools create -t nebulastream/pong:<version> \
       nebulastream/pong:<version>-arm64 nebulastream/pong:<version>-amd64
   ```

   Push only `nebulastream/pong` tags; the development images stay local.

## Running

```
uv run pong.py                                   # game + NES (both roles) + viewer
uv run pong.py demo --nes both --nes-score count # NES referees, plays P2, and keeps the score shown on screen
uv run pong.py play                              # the game alone, keyboard
uv run pong.py record --out runs/x --clock fast --duration 300
uv run pong.py replay runs/x --nes monitor --nes-score read   # NES analyzes a recording, then eval
uv run pong.py eval runs/x                       # truth vs. NES metrics of a run directory
uv run pong.py golden --out testdata             # golden frames for the NES image-function gtests
```

`--no-viewer` runs headless; `--record DIR` also writes a run directory during a demo, which is NES's run directory
too (without it, NES's is `~/.cache/pong-nes/workdir`, or `--nes-workdir`). Keys in the window: W/S and
Up/Down move the paddles (in `auto` mode a key takes over from the AI), 1/2 award a point, R resets the ball, P pauses,
N toggles the NES panel, Esc quits. `uv run pong.py --help` lists the rest.

### What NES does: `--nes` and `--nes-score`

| `--nes` | Queries | NES affects the game |
|---|---|---|
| `off` | none | – |
| `monitor` | Q1–Q4 | never: its results appear only in the NES panel and in eval |
| `referee` | Q1–Q4, Q5 | the game has an external referee and waits for NES's `award_point` |
| `player` | Q1–Q4, Q6 | NES alone drives paddle 2 (no AI fallback) |
| `both` (default) | Q1–Q4, Q5, Q6 | both |

| `--nes-score` | NES does |
|---|---|
| `off` (default) | nothing |
| `read` | reads both scores from the 7-segment band with `IMAGE_READ_7SEG` (Q7) |
| `count` | counts its own goals (Q8); with an interactive role, the game displays NES's count |

### Reaction times (Q4)

Q4 measures how fast each player reacts: the time from the ball turning toward them to their paddle starting to
move. A turn is the first frame that shows the ball moving toward the player again, after the other paddle's hit or
on a serve; a start is the first frame that shows the paddle moving after a frame in which it stood still. A
reaction is the first start after a turn at which the paddle stood still. An earlier start, a turn away or the ball
leaving the field in between ends the turn's chance, so that a paddle returning to the center after its own hit, or
after a goal, is no reaction. Q4 sends `{player, turn_frame, frame, frames}` per reaction; the panel shows each
player's latest one next to the truth's, and `eval` compares them with the truth (`Reactions` in `evaluation.py`, the same
definition over the true positions) and reports how many frames after the start NES's result arrived.

SQL has no state that remembers a player's latest event, so a start looks it up with an ASOF join over `hist`: every
`hist` row is on the right side, so that the watermark passes each frame, but only events carry the key that a start
asks for (`ON one = e_key`). Turns are timed at 2 × frame and starts at 2 × frame + 1, so that a start does not find
itself and does find a turn of its own frame.

The AI reacts in 3 or 4 frames (`--reaction-ms 100`, plus up to a frame for where in a frame the hit falls), NES as
player 2 in 1: it sees the turn in its frame, and its command moves the paddle in the next.

### Objects as location streams: `--nes-locations`

`--nes-locations ball,p1,p2` (any subset; `p1` is the left paddle, `p2` the right one) leaves those objects out of the
video that NES receives, and sends NES their locations as streams instead. NES cannot see them in the pixels: the frame
shows the field where they are. Each object has its own stream of JSON lines with the object's center
(`{"FRAME":…,"SEAL":0,"FOUND":…,"X":…,"Y":…}`, the coordinates that NES's detection reports; `FOUND` is 0 while the ball
is off the field), which NES reads with a TCP source. Q1a then detects only the objects still in the video, and Q1b
joins the location streams in (ASOF join), so the features have the same schema and every later query is unchanged.
Without a detected object the video still sets the pace: its frame ids are what the location streams join on.

After each frame's line comes a seal line, the same with `"SEAL":1`. An ASOF join emits a row only once the other
side's watermark, the latest time it has seen, is past the row's time; with one line per frame, each frame would wait
for the next frame's line, one frame (33 ms) of latency. Q1b gives a seal line the next frame's time (frame + seal), so
it moves the watermark past the frame at once, and matches only lines with `SEAL` 0 (`ON seal = …`), so a seal line is
never taken as a location. The time stays the frame: the pipe hands Q1b's watermark on to every query that reads
`feat`.

The window shows the whole game; the NES panel shows the frame that NES received, with the streamed objects' boxes in
green. A recording made with the flag (`demo --record` or `record`) has the objects left out of its video and the mode
in `meta.json`, and `replay` serves the location streams from `truth.jsonl`, in step with the video. In `eval`, the
position error of a streamed object is the round trip of its own location.

### Video codec: `--codec`

`--codec mjpeg` (the default, at `--jpeg-quality 85`) makes every frame a keyframe, so NES can start at any frame.
`--codec libx264` sends H.264 (zerolatency, no B-frames, a keyframe every second). Its video is about 45 times smaller
(1.4 MB instead of 64 MB for 180 s), and NES starts at the next keyframe, up to a second after it connects. Otherwise
NES's results are the same: on the same 180 s game replayed, ball p99 0.66 px, 8 of 8 goals one frame after, and 121 of
121 reactions to the frame; live, every result arrives one frame after its frame (p99), as with MJPEG.

### Ports

The script listens on `--port-base` (default **27000**) plus fixed offsets: video +0, inputs +1/+2, location streams
+3 (ball), +4 (p1), +5 (p2), features +100, events +101, stats +102, score +103, reactions +104, commands +200/+201. NES connects to them from its container through
`host.docker.internal`. The default is not 7000 as first planned, because the macOS AirPlay receiver listens there.

## NES functionality the demo uses

| Addition | What it is |
|---|---|
| `IMAGE_FROM_RAW(raw, w, h, format)` | wraps raw pixels (1 = bgr24, 2 = hsv24, 3 = gray8) as an image value: a VARSIZED with a 24-byte header (`NIMG`, size, origin, format) |
| `IMAGE_CROP(img, x0, y0, x1, y1)` | crop; keeps the origin, so later coordinates stay in the original image's space |
| `IMAGE_BGR2HSV(img)`, `IMAGE_IN_RANGE(img, lo×3, hi×3)`, `IMAGE_MORPH_OPEN(img, k)` | color conversion, thresholding to a mask, morphological opening (OpenCV) |
| `IMAGE_LARGEST_BLOB(img, minArea, maxArea)` | UINT64: bit 0 found, bits 1–16 and 17–32 the centroid × 4, bits 33–56 the area |
| `IMAGE_READ_7SEG(img, x0, y0, x1, y1, digits, threshold)` | INT64: the number shown by a row of 7-segment digits, −1 if a digit is unreadable |
| `BITS(value, offset, width)` | extracts a bit field (unpacks `IMAGE_LARGEST_BLOB`) |
| `REFLECT(v, lo, hi)` | folds a value into `[lo, hi]` like a ball bouncing between two walls (NES as player 2) |
| Video source: `PTS`, `FORMAT`, `OPTIONS`, `PTS_TIME_BASE` | the frame id travels as the PTS; `FORMAT nut` and probe options make a TCP stream start immediately |
| Video source: frame memory backpressure | a file or a fast stream no longer fails the query when the worker's unpooled memory runs out: the source keeps at most 16 frames in flight and waits for memory |
| Keyless window aggregations: one hash bucket, pooled | an aggregation without `GROUP BY` uses a single bucket, and a slice's hash map takes a pooled buffer when it fits. Before, every slice pinned a whole unpooled chunk of its worker thread; with image functions on the same threads that exhausted the memory after ~130 frames |

## Results (Apple Silicon, Colima, 2026-12-01)

| Run | Positions (p99) | Goals | Latency | Score |
|---|---|---|---|---|
| replay, 120 s, `monitor` + `read` | ball 0.66 px, paddles 0 px | 6/6, 1 frame | – | exact on every frame |
| replay, 180 s with 30 `reset_ball`s, `monitor` + `count` | ball 0.65 px | 8/8, 1 frame; no false goals | – | 34 of 5390 frames differ (the window advance) |
| live, 10 min AI vs. AI, `monitor` + `read` (I1) | ball 0.66 px, paddles 0 px | 29/29, 1 frame | – | exact on every frame |
| live, 10 min AI vs. NES, `both` + `count` (I2) | ball 0.66 px, paddles 0 px | 25/25, 1 frame; NES awarded every point | goal → awarded 2 frames (p50 = p99); NES player p50 1, p99 1 frame | final 0:25 equals truth; 69 of 17950 frames differ, update delay p50 5, max 9 frames |

In I2, NES as player 2 returned every ball: the default AI misses on purpose (`--aim-error-px 45`), NES's predicted
intercept doesn't. No video frames were dropped and no tick was late in any run.

Q4 (2026-12-03): a replay of a 180 s AI vs. AI recording found 121 of 121 reactions, each to the frame of the truth's,
from the video as well as with every object streamed; live, 60 s of AI vs. NES, 46 of 46, each arriving one frame
after the start (p99).

The Q1a chain (crop, HSV, threshold, opening, blob for three objects, plus two score reads) costs 1.15 ms per 640×480
frame on one thread (`image-ops-test`).

## Tests

```
uv run --no-project --with pytest --with numpy --with av python -m pytest demo/pong/tests -q
PONG_NES_IMAGE=nebulastream/pong:dev uv run --no-project --with pytest --with numpy --with av --with pygame-ce \
    --with "nebulastream==0.1.0.dev1" --index https://test.pypi.org/simple/ --index-strategy unsafe-best-match \
    python -m pytest demo/pong/tests/test_integration.py      # 60 s live run against the image
```

On the NES side:

- gtests: `image-ops-test` (golden frames from `testdata/`, raw and after MJPEG q85) and `image-logical-function-test`;
- systests: `function/Bits.test`, `function/Reflect.test`, `function/image/Image.test` (each `IMAGE_*` function on
  small inline images), `function/image/ImagePong.test` (Q1a's chain on a lossless recording through the Video
  source), `operator/join/AsOfJoinPongRules.test` (Q2's ASOF history and Q2b's event rules on crafted scenes, including
  a ball that vanishes mid-field), `windows/SlidingWindowRunningCount.test` (Q8's running count on the same scenes) and
  `operator/join/AsOfJoinPongReaction.test` (Q4 over Q2 on scenes for each case of the definition).

`testdata/` is regenerated with `pong.py golden --out testdata`, and the systests' expected values with the scripts in
`systests/` (each names its command). The expected values come from numpy/OpenCV or a Python version of the rules,
not from NES.

## Known limitations and follow-ups

- **Q8 is a stand-in for a cumulative window.** NES has no running aggregate, so Q8 uses a sliding window as long as
  the game. NES opens sliding windows at time 0 at the earliest, so the query shifts the time by the window size to
  get a count from frame 0 on. The slice store keeps each open window's slice list, which grows with
  (size / advance)², so the window is bounded to 10 minutes (10-frame advance, about 80 MB). In a longer game, goals
  older than 10 minutes drop out of the count. A cumulative window in NES would replace it.
- **Pipe consumers that start late miss frames.** A query that joins a running pipe starts at its next buffer. The
  queries start in pipe order, each stage once the previous one runs on the worker (its pipelines compiled, its
  sources started), and `replay` holds the video back until all of them run; in a live game, the first frames can
  reach only some of the queries.
- **NES's TCP source and sinks don't reconnect cleanly**: a restart of the script means restarting the queries, and
  sinks may resend after a reconnect (the script deduplicates by frame).
- **NES doesn't read the players' inputs.** The script publishes each paddle's input (ports +1/+2), but no query reads
  it: NES sees a paddle only in the video or in its location stream. A paddle position derived from the inputs would
  need a running sum that stops at the field's edges, which NES cannot express.
- The `nebulastream` SDK is on TestPyPI only.
