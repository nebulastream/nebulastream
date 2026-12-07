# Multi-modal stream processing workloads

Game-like applications ("workloads") that a stream processing engine (SPE) watches and acts on: the workload renders
video and other streams, the engine reads them and sends results and commands back, and the workload, which knows the
true state, judges what the engine did. So far there is one workload, [Pong](pong/README.md), and one engine,
NebulaStream.

```
demo/
  harness/          shared by every workload; knows neither a workload nor an engine
    spe.py          the interface to an engine: Run (what the engine is told), Spe (an adapter), Engine (runs one)
    video.py net.py clock.py record.py replay.py viewer.py util.py
  spes/             engine adapters, one module per engine; know no workload
    nes.py          NebulaStream: a worker container driven through the nebulastream SDK
  pong/             a workload; pong.py is its entry point
    streams.py      the contract: what an engine is told about a run, and the streams it reads and writes
    game.py         the game; knows no engine
    evaluation.py   the engine's output against the game's truth
    app.py          runs it all: game loop, streams, engine, viewer, recording, replay, CLI
    spe/nes.py      what NebulaStream runs for Pong: its sources, sinks and SQL
```

## What the engine does, and what the workload does

The workload listens on a TCP port per stream, and the engine connects. The engine gets a `Run`: the workload's
parameters, its streams (name, direction, port, format, fields) and the host that reaches them. The workload's
`streams.py` says what each stream means and which ones a run needs; an engine's implementation of the workload
(`<workload>/spe/<engine>.py`) sees only that, never the game.

Every run directory shows both sides:

| File | What |
|---|---|
| `run.json` | what the engine was told: the parameters and the streams |
| `deployment.sql` (NES) | what the engine ran: its sources, sinks and queries, as the adapter's `plan()` wrote them |
| `worker.log` (NES) | the engine's log |
| `meta.json`, `truth.jsonl`, `video.*` | the workload's recording: its settings, the true state per frame, the video it sent |
| `nes.jsonl` | everything the engine sent back, as it arrived |

## Adding an engine

1. `spes/<engine>.py`: a class with `name`, `status` and three methods (`harness/spe.py`, `Spe`):
   `plan(run)` returns what the engine will run as files for the run directory, `deploy(run)` starts the engine and
   returns once everything runs, `stop()` stops it and leaves its logs in the run directory.
2. `<workload>/spe/<engine>.py`: the engine's implementation of the workload, from `run.params` and `run.streams`.

For now, Pong picks the engine in `make_spe()` (`pong/app.py`).
