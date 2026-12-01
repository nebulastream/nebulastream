# Lite worker prototype: how to reproduce

This directory reproduces the lite worker prototype and the measurements taken on it: the image size, the large
systests in compiled mode, the build and edit-cycle times, and the needmi workload check. It is written for a person or a
coding agent on another machine. The prototype is a single commit (`prototype: lite worker without OpenVINO and
LLVM/MLIR`) on main at 302e33a26e; this directory is a second commit on top of it.

## What the prototype changes

The published `nebulastream/nes-worker:latest-x64` is 1.25 GB on disk and about 417 MB to download. Most of it is not
NebulaStream: the unstripped binary (about 500 MB of debug info), the OpenVINO model converter with its Python
environment (358 MB, which the worker never runs), and OpenVINO plus LLVM/MLIR linked into the binary (together about
70 % of its code).

The lite build removes those:

| Change | Where |
| --- | --- |
| `NES_ENABLE_INFERENCE=OFF`: inference compiles to stubs that throw | `nes-inference/` |
| `NES_NAUTILUS_BACKEND=asmjit`: nautilus' asmjit backend instead of MLIR, so no LLVM/MLIR is linked | `nes-nautilus/CMakeLists.txt`, `LowerToCompiledQueryPlanPhase.cpp` |
| nautilus built without its MLIR backend (the vcpkg port always enables it) | `docker/lite/build-nautilus-lite.sh` |
| a development image without vcpkg's nautilus package, else both copies of its headers get included | `docker/lite/DevelopmentLite.dockerfile` |
| linked against libc++ only, with packed relative relocations | `CMAKE_EXE_LINKER_FLAGS`, see `lite.sh configure` |
| image `FROM scratch`: the stripped binary plus exactly the shared libraries it loads | `docker/lite/WorkerLite.dockerfile` |

`LowerToCompiledQueryPlanPhase.cpp` also disables nautilus' IR optimization passes for every backend: with them,
asmjit-compiled code for systest `guide/guide10` crashed the worker thread.

## Results to expect

Measured 2026-11-27 and 2026-11-28 on x86-64 Linux (Threadripper PRO 5965WX, 24 cores, 62 GB RAM, Docker 28.2).

| Measurement | Result |
| --- | --- |
| Image size | lite 43.6 MB on disk, 16.6 MB gzip; standard 1.25 GB, about 417 MB |
| Large systests, compiled mode, 33 queries | all pass; lite 341 s, MLIR 301 s in total; per query geomean 1.12× slower (queries of at least 1 s) |
| Clean worker build, no ccache, no tests | standard 212 s, lite 207 s: the lite build is not faster; configure 3 to 4 s |
| Rebuild after editing one plugin `.cpp`, ccache off | 6.5 to 12.8 s (TCP sink, MQTT sink and source, CSV and JSON input formatters) |
| Rebuild after editing a plugin header (4 files) / `Sources/Source.hpp` (36 files) | 11.3 s / 19.1 s |
| Package the lite image after a rebuild | 1.6 s |
| Rebuild of all targets after a plugin edit | 34.8 s, of which 25 s relinks 67 test executables one at a time |
| needmi workload on `lite-charite` | all 12 alert queries deploy and run; alerts identical to the standard image for 10, the other 2 differ by when the ODBC source's watermark starts |

Only build the targets you need: `--target nes-single-node-worker` keeps a plugin edit at one compile and one link.

## Prerequisites

- Linux (or a Linux VM such as Colima) with Docker and BuildKit, x86-64 or arm64. `ARCH` (x64 or arm64) selects the vcpkg
  triplet and defaults to the Docker server's architecture. The measurements below are from x86-64.
- Memory: builds run with a 48 GB container limit and link one executable at a time. The large systests need about 44 GB.
- Disk: the development images are about 6 GB each, the large systest data several GB.
- The standard development image is pulled from Docker Hub. Its tag is the hash of `docker/dependency` at this commit; if
  you move the branch onto a newer main, pass that commit's image as `DEV_IMAGE`.

## Build the lite worker image

Run everything from the repository root. `lite.sh` runs each build step in a development container, with the repository
mounted at `/tmp/nebulastream` and your ccache directory mounted too.

```bash
git fetch origin prototype/lite-worker-repro && git checkout prototype/lite-worker-repro
R=docker/lite/repro
$R/lite.sh dev-images     # pulls the standard development image, derives nebulastream/nes-development:lite-52245ced
$R/lite.sh nautilus       # downloads the port's nautilus revision (SHA512 checked), applies its patches, builds it without MLIR
$R/lite.sh configure      # cmake-build-lite, with tests and the large systests
$R/lite.sh build nes-single-node-worker nes-cli
$R/lite.sh image          # nebulastream/nes-worker:lite

docker image ls nebulastream/nes-worker:lite
docker save nebulastream/nes-worker:lite | gzip -6 | wc -c
docker run --rm -p 8080:8080 nebulastream/nes-worker:lite -- --grpc=0.0.0.0:8080
```

The worker's command line on main needs `--` before the worker options.

## Edit cycle: change a plugin, get a new image

```bash
$R/edit-cycle.sh            # add --touch to also time the other plugin files from the table above
```

It applies `edit-cycle/tcp-marker.patch`, which makes the TCP sink send a marker line when it connects. Then it times the
worker rebuild with ccache off and the image build, and runs a generator to TCP sink query on the new image and on
`nebulastream/nes-worker:lite`. The marker must arrive only from the new image. Finally it reverts the patch and
rebuilds. Expected: about 8 s from edit to image, then the marker followed by the rows `1,10` to `4,40`.

To iterate without building an image at all, mount the rebuilt binary into the existing one. This works because the
image holds the libraries of the development image the binary was built in:

```bash
docker run --rm -v "$PWD/cmake-build-lite/nes-single-node-worker/nes-single-node-worker:/usr/bin/nes-single-node-worker:ro" \
    nebulastream/nes-worker:lite -- --grpc=0.0.0.0:8080
```

## Large systests

```bash
$R/lite.sh build systest nes-single-node-worker test-data     # test-data downloads the large data set once
$R/large-systests.sh /tmp/large-lite.log

# Baseline: the standard MLIR build of the same source, reading the lite build's test data
FLAVOR=standard $R/lite.sh configure
FLAVOR=standard $R/lite.sh build systest nes-single-node-worker
FLAVOR=standard DATA=/tmp/nebulastream/cmake-build-lite/nes-systests/testdata $R/large-systests.sh /tmp/large-mlir.log

python3 $R/tools/compare-large.py /tmp/large-lite.log /tmp/large-mlir.log
```

systest starts two workers (source node and sink node), each with its own memory budget, so the resident set reaches about
twice `--worker.total_memory_in_bytes`. The script uses 16 GiB per worker, which the hash-join Nexmark queries need. Do
not run it while anything else builds.

## Build times

```bash
$R/build-times.sh    # clean configure + worker build, standard then lite, ccache and tests off
FLAVOR=lite BUILD_DIR=cmake-build-time-lite $R/lite.sh exec bash -c 'cd "$BUILD_DIR" && ninja -t targets all' > /tmp/targets.txt
python3 $R/tools/ninja-stats.py /tmp/targets.txt cmake-build-time-lite/.ninja_log
```

`ninja-stats.py` splits the time into compiling, linking and archiving. Expect compiling to be about 97 %, at about 14.5 s
per file on average. For timing a rebuild after `touch`, set `CCACHE_DISABLE=1`; otherwise ccache answers in about 1 s.

To see where a `docker build` spends its time:

```bash
s=$(date +%s.%N)
docker build --progress=rawjson --build-arg LIB_IMAGE=$($R/lite.sh dev-image) -t lite-timing \
    -f docker/lite/WorkerLite.dockerfile cmake-build-lite/nes-single-node-worker 2> /tmp/raw.json
python3 $R/tools/vertex-times.py /tmp/raw.json "$s" "$(date +%s.%N)"
```

This is how the image build went from 3.0 s to 1.6 s: copying a directory into `/` from a stage that reruns on every new
binary cost about 1.2 s even when BuildKit reported the result as cached. `WorkerLite.dockerfile` therefore builds the
files that do not depend on the binary in a separate `root` stage.

## Charite flavor and the needmi check

needmi runs the charite plugins (ODBC source, HTTP sink, LOOKBACK). They live on branch `prototype/lite-worker-charite`:
the lite commit plus a merge of `prospective-study-charite`, with the ODBC source and HTTP sink ported to main's
configuration system. Its `WorkerLiteCharite.dockerfile` builds on Ubuntu 26.04 with unixODBC, Microsoft's SQL Server
driver, and the `grpc_health_probe` that needmi's health check runs (copied from `nebulastream/nes-worker:latest-x64`).

That branch does not contain this directory, so copy it out before switching:

```bash
cp -r docker/lite/repro ~/lite-repro
git checkout prototype/lite-worker-charite
FLAVOR=charite ~/lite-repro/lite.sh dev-images
FLAVOR=charite ~/lite-repro/lite.sh configure
FLAVOR=charite ~/lite-repro/lite.sh build nes-single-node-worker nes-cli
FLAVOR=charite ~/lite-repro/lite.sh image      # nebulastream/nes-worker:lite-charite
```

The nautilus build in `cmake-build-nautilus-lite` is ignored by git, so it survives the checkout and is reused.

The side-by-side harness that compared the alerts of both images is not in this public repository, because it builds on
the private needmi-alert repository. A plain check is enough to see that the image works: start needmi-alert's deploy
stack with this override of its worker service, then check that the alert queries deploy and alerts arrive.

```yaml
services:
  nebulastream-worker:
    image: nebulastream/nes-worker:lite-charite
    command: ["--", "--grpc=0.0.0.0:8080"]
```

needmi's local topology sets `timezone_offset_hours: "2"` (summer time). The ODBC source starts its watermark at UTC plus
that offset, so in winter it starts an hour ahead of the database clock and `VITAL_VALUES` matches nothing. Set it to the
database's actual offset when testing.

## Pitfalls

- Build only in the development containers. A lite build needs the lite development image, and the image must be built
  from the same development image as the binary, because it copies that image's libraries.
- The scratch image has no `ld.so.cache`, so the loader searches only its built-in directories. Every library goes next
  to libc; libc++ lives under `/usr/lib/llvm-*/lib` in the build image and would not be found there.
- Without `-stdlib=libc++` in the linker flags the binary still needs libstdc++.
- The build links one executable at a time (`ccov_serial_pool`). Parallel links can exhaust memory.

## How much work the real thing would be

Estimates from the prototype, about a week in total:

- Packaging only, no code changes: strip the published binary and drop the OpenVINO converter from the worker image.
  About a day; the download goes from about 417 MB to about 110 MB.
- Inference as a build option, with the stubs above: about a day.
- An asmjit flavor next to MLIR: a nautilus port feature without MLIR, a second set of development images, CI: 3 to 5 days.

## Files

| File | Purpose |
| --- | --- |
| `lite.sh` | development images, nautilus, configure, build, image, exec; flavors `lite`, `charite`, `standard` |
| `edit-cycle.sh`, `edit-cycle/` | plugin edit to running image, with timing and a marker check |
| `large-systests.sh` | large systests in compiled mode |
| `build-times.sh` | clean build times, standard against lite |
| `tools/compare-large.py` | per-query runtimes of two systest logs |
| `tools/ninja-stats.py` | build time by compile, link and archive, from `.ninja_log` |
| `tools/vertex-times.py` | per-step timing of a `docker build` |
