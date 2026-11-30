# Inference memory benchmark

Measures the memory and throughput of `MODEL_INFERENCE` queries on a single worker.
It produces the numbers of the design document [Accounted Model Memory for Inference](../../../docs/design/20261130_accounted_model_memory_for_inference.md) ("Proof of Concept").

Each run starts `nes-single-node-worker`, pipes a SQL script into `nes-repl`, which submits the query over gRPC and waits until it ends, and samples the worker's memory (`RssAnon` in `/proc`) every 10 ms.
The query reads a CSV file of random floats, applies one model in `K` `UNION` branches (`K` operators of one registration), and writes to a file sink.
"During" is the time while the sink grows, i.e. while the worker produces tuples and all compiled models exist.
A run counts only if `nes-repl` exits 0, the worker is alive, the sink holds all tuples, and "during" has at least 10 samples.

The benchmark needs Linux (`/proc`), the ports `localhost:8080` and `localhost:9090`, and `ovc` on the `PATH`.

## Reproducing the design document

### 1. Build the binaries

Two builds: the proof of concept, and the commit it is based on, for the numbers before the change ("main").
Build them in the development container (see `docs/development/development.md`), in release mode:

```shell
git clone https://github.com/nebulastream/nebulastream.git nes-poc
git -C nes-poc checkout poc-inference-memory-optimization
git clone https://github.com/nebulastream/nebulastream.git nes-base
git -C nes-base checkout d462a3a0c9   # the base of the proof-of-concept branch

for repo in nes-poc nes-base; do
  docker run --workdir $(pwd)/$repo -v $(pwd):$(pwd) nebulastream/nes-development:local \
    cmake -B build -DCMAKE_BUILD_TYPE=Release
  docker run --workdir $(pwd)/$repo -v $(pwd):$(pwd) nebulastream/nes-development:local \
    cmake --build build -j --target nes-single-node-worker nes-repl
done
```

Run the benchmark where the binaries run: inside the same container, or on a host with the same libraries.
The development image ships `ovc` (`/usr/local/bin/ovc`).

### 2. Generate the models

```shell
cd scripts/benchmarking/inference-memory
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python gen_models.py
```

`gen_models.py` writes the models to `data/model/` (about 230 MB) and their sizes `S` after conversion to `data/model/models.json`.
The models are deterministic (fixed seed), so every run generates the same models the design document measured.
`S` can differ by a few bytes, since the converted model embeds the path it was converted to.

| Model | Hidden layers | `S` |
|---|---|---|
| `mlp_tiny` | 1 × 16 | 4.1 KB |
| `mlp_8m` | 3 × 1024 | 8.1 MiB |
| `mlp_48m` | 4 × 2048 | 48.2 MiB |
| `mlp_128m` | 3 × 4096 | 128.3 MiB |

All MLPs take 16 FP32 values and return 4; their intermediate results are small (`a ≪ S`).
`gen_models.py` also generates three CNNs, which the benchmark does not run yet (F5 in the design document).
`iris` comes from the repository (`nes-systests/testdata/model/iris.onnx`).

The models are generated, not committed: `mlp_48m` alone is 51 MB, and `mlp_128m` exceeds GitHub's file size limit.

### 3. Run

```shell
POC=../../../../nes-poc/build      # adjust to where the builds are
BASE=../../../../nes-base/build
BENCH=".venv/bin/python bench.py \
  --dev-repl $POC/nes-frontend/apps/nes-repl --dev-worker $POC/nes-single-node-worker/nes-single-node-worker \
  --uses 3 --threads 8 --repeats 3"
```

| Design document | Command | Expected (medians, in `S`, over the same query without a model) |
|---|---|---|
| before: per-thread copies, `K (2 + T) S + K T a` | `$BENCH --main-repl $BASE/nes-frontend/apps/nes-repl --main-worker $BASE/nes-single-node-worker/nes-single-node-worker --models mlp_48m --modes THROUGHPUT --model-memory 4294967296 --tag poc` | `main`: about 31.4 |
| proof of concept, Copy: `(2 + K T) S + K T a` | `$BENCH --models mlp_48m --modes THROUGHPUT --model-memory 4294967296 --tag poc` | about 26.1, `case/N` = `copy/1` |
| proof of concept, Shared(`T`): `(2 + K) S + K T a` | `$BENCH --models mlp_48m --modes MEMORY --model-memory 4294967296 --tag poc` | about 5.0, `shared/8`, 1.7 to 1.8 times the tuples/s of `THROUGHPUT` |
| 512 MiB budget | `$BENCH --models mlp_48m --modes MEMORY THROUGHPUT --model-memory 536870912 --tag poc-512` | `MEMORY`: about 4.9, `limit` = `within`; `THROUGHPUT`: fails (operators decide one at a time, F1) |
| iris: Copy about three times faster than Shared | `$BENCH --models iris --modes THROUGHPUT MEMORY --model-memory 4294967296 --tag poc` | `vs THROUGHPUT` of `MEMORY` about 0.33; `/S` shows `n/a` (iris is below the measurement noise) |

With a budget of 4 GiB, `THROUGHPUT` copies whenever the copies fit, so it measures the Copy case; `MEMORY` never copies, and for these MLPs (`S / â >= T`) runs Shared(`T`).
The run-to-run variation is about 0.8 `S` in memory and about 20% in throughput.
`case/N` comes from the `MODEL_INFERENCE:` line of the worker log, which a release build does not write; it shows `?` there.

The first run calibrates the number of input rows so that the query runs about two seconds, and stores it with the runs of the query without a model in `results/persistent.json`.
Later invocations reuse them; delete the file to start over.

## Output

Per model and (`K`, `T`), the terminal shows one table with a row per variant: `main` (with `--main-*`) and one row per `--modes` value.
Values are medians over the runs; `!` marks a value whose half range over the runs exceeds 5% of it.

| Column | Meaning |
|---|---|
| `config` | the model inference mode, or `main` |
| `case/N` | case and streams per `MODEL_INFERENCE` operator, from the worker log; `?` if absent, `-` for main |
| `model /S` | (worker memory while running - the same query without a model) / `S` |
| `peak /S` | (worker peak over the whole run - the same query without a model) / `S` |
| `deploy peak /S` | (worker maximum before the first output - the same query without a model) / `S` |
| `peak in` | `deploy` (before the first output) or `running` |
| `during/limit` | (worker memory while running - worker at start) / (`total_memory_in_bytes` + `model_memory_in_bytes`) |
| `peak/limit` | (worker peak - worker at start) / (`total_memory_in_bytes` + `model_memory_in_bytes`) |
| `limit` | over all runs: `within`; `OVER while running`; `OVER at deployment` (only before the first output); `OVER at peak` (a later peak) |
| `tuples/s` | rows × `K` / duration of the "during" window |
| `vs THROUGHPUT` | tuples/s relative to the `THROUGHPUT` row |

A run above the limit while running means that the formulas or their values are wrong; a run above it only at deployment means memory that is not reserved.

After each table, the benchmark prints the runs stored per `--tag` and mode for the same settings, so that several builds can be compared, and a breakdown of the memory while running into payload, parsed model, repacked weights and streams; `r` is what the formulas do not explain.

Files in `results/<timestamp>/`:

| File | Content |
|---|---|
| `summary.md` | the terminal tables as Markdown |
| `frontend.txt` | memory of `nes-repl` and of `ovc` per variant |
| `traces/` | per run: worker memory over time and the time of the first output |
| `raw.jsonl` | every run of the invocation |
| `work/` | query, logs and output of failed runs |

## Options

| Option | Default | Meaning |
|---|---|---|
| `--dev-repl`, `--dev-worker` | none | binaries of the build under test |
| `--main-repl`, `--main-worker` | none | binaries to compare with; without them, the query without a model runs on the dev binaries and `main` is not shown |
| `--models NAME [NAME ...]` | `mlp_48m` | generated MLPs or `iris` |
| `--modes MODE [MODE ...]` | worker default | one dev variant per mode: `THROUGHPUT`, `MEMORY` |
| `--model-memory BYTES` | worker default (512 MiB) | `worker.model_memory_in_bytes` |
| `--uses K [K ...]` | `1 3` | `MODEL_INFERENCE` operators of one registration, in `UNION` branches |
| `--threads T [T ...]` | `1 2 4 8` | worker threads |
| `--repeats N` | `3` | runs per variant and (`K`, `T`) |
| `--tag NAME` | `git describe` of this repository | name under which dev runs are stored for the per-build table |
| `--total-memory BYTES` | 32 MiB | `worker.total_memory_in_bytes` |
| `--buffer-size BYTES` | `1024` | operator buffer size |
| `--unpooled-fraction F` | `0.5` | share of the buffer budget for unpooled buffers |
| `--inflight N` | `64` | buffers a source may have in flight |
| `--target-seconds X` | `2.0` | calibrated duration of the query at `K = 1`, `T = 1` |
| `--min-samples N` | `10` | minimum samples while the query runs |
| `--query-timeout S` | `600` | per run |
| `--interval S` | `0.01` | sampling period |
| `--store FILE` | `results/persistent.json` | stored runs |
| `--refresh` | off | measure the query without a model and `main` again |
| `--show-worker-output` | off | print the worker's output after each run |
