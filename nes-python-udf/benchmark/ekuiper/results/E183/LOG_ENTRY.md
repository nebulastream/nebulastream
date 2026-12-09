## E183: eKuiper as a third system, titanic case (2026-12-09)

**Index row.** E183 | 2026-12-09 | Titanic (port level) in LF Edge eKuiper 2.4.5: Python functions run in a separate process, one JSON request and reply over an nng socket per row and function; one Python call costs 0.25-0.47 ms per row, of which the Python work is 0.016-0.027 ms. End to end 1.06 ms per row: 3.5x Flink process, 22x NES IN_PROCESS, 64x NES INLINE. The native onnx() model costs 0.007 ms per row (onnxruntime, one thread). onnx() needs a patched build; the text models do not run in it | c5f8fc9a26 | titanic_systems.png

**Question.** Is eKuiper a useful further baseline for Python UDFs and ML inference, and how does it compare with NES and Flink?

**Setup.**
- eKuiper 2.4.5 (Go, LF Edge), release `kuiper-2.4.5-linux-amd64.tar.gz`, in /data-ssd/lukas/ekuiper. Setup and limits: `ekuiper/setup/README.md`.
- Python: portable plugin `ekuiper/plugin/mlpy.py` (Python 3.12, eKuiper SDK from the v2.4.5 source, numpy 2.1.3). The case's port_pre and port_post unchanged; tensors go as lists of numbers (JSON has no bytes).
- Model: eKuiper's `onnx()` function (Go plugin, onnxruntime through onnxruntime_go). It loads onnxruntime from /usr/local/onnx/lib only; `ekuiper/setup/ekuiper-2.4.5-onnx-env.patch` reads the path from ONNXRUNTIME_LIB and the threads from ONNXRUNTIME_THREADS (here 1, as NES). kuiperd and the plugin built with Go 1.25.4 (as the release). onnxruntime 1.32.0: the bundled 1.17.1 and also 1.30.1 reject the model (ONNX IR version 14).
- `ekuiper/ekuiper_bench.py`: file source (JSON lines, whole multiples of the 17 inputs: 8500 and 34000 rows), nop sink, rule option `disableBufferFullDiscard` (else eKuiper drops rows when a buffer is full: 1772 of 8500 in a first try). Time per row = (large - small) / (rows large - rows small), best of 2. Each run checks that the sink got all rows.
- Check: the e2e results on the 17 inputs equal the suite's post results (labels and probabilities).
- `results/E183/run_all.sh`, after CPUs 8-15 were quiet for 60 s; kuiperd on CPUs 8-15. Load average 0.4 at the start, 3.2 at the end. Repeat of ident, pre and post: `repeat.jsonl`.

**Result** (ms per row):

| Shape (SQL) | eKuiper |
|---|---|
| plain rule (`SELECT row`) | 0.023 |
| ident (Python function, returns its argument) | 0.25 (repeats 0.28, 0.43) |
| pre | 0.48 (repeat 0.47) |
| post | 0.47 (repeat 0.47) |
| model (`onnx("titanic", features)`) | 0.029 (model alone 0.007) |
| e2e (`titanic_post(onnx("titanic", titanic_pre(row)))`) | 1.06 |

Titanic end to end (NES and Flink from E182): NES INLINE 0.016, NES IN_PROCESS 0.049, Flink thread 0.22, Flink process 0.30, eKuiper 1.06.

- The cost is the Python call. The same functions called directly with the plugin's JSON encoding take 0.016 ms (ident) and 0.027 ms (pre). The rest (0.2-0.45 ms per call) is the synchronous round trip from the Go process to the Python process and back, for each row and each function. eKuiper does not batch rows for a Python function.
- The ident value varies between runs (0.25-0.43 ms); pre and post stay at 0.47 ms.
- The native model is cheap: 0.007 ms per row, less than OpenVINO in NES (0.013-0.025 ms as a difference of queries) and much less than OpenVINO through Python in Flink (0.21 ms).
- eKuiper without Python (0.023 ms per row for a plain rule, about 44,000 rows/s on one rule) is slower than NES and Flink for the same data.

**Why a Python call costs so much (added 2026-12-09, `transport/run.sh`, `transport/results.txt`).** One round trip of a ~140-byte message between two Python processes, server on CPU 9, client on CPU 10, 20,000 round trips:

| Transport | µs per round trip | client threads | client context switches per round trip |
|---|---|---|---|
| pynng REQ/REP (eKuiper's function channel, pynng 0.8.1) | 188 (repeat 188) | 32 | 18.7 (repeat 18.3) |
| plain Unix stream socket | 22 (repeat 20) | 1 | 1.0 |

- nng moves each message through its own worker threads (32 in the process): the calling thread waits while I/O and callback threads hand the message on, so one round trip costs about 18 thread switches on the client side alone. A plain socket costs one.
- So pynng alone is about 190 µs of the 250-470 µs per call; the Go side (mangos goroutines, JSON of the arguments and of the function context per call) adds the rest. The Python work is 16-27 µs.
- The cost is per row and per function, because eKuiper sends one row per request and waits for the reply before the next row.

**Limits of eKuiper for the suite.**
- onnx(): fixed input shapes only, and the first input and output must have the same element type. sst2 and minilm (int64 inputs, dynamic shapes, float outputs) do not run; titanic and mobilenet can. No OpenVINO.
- Prebuilt onnx plugin: needs root (/usr/local/onnx). The `-full` release needs libzmq.
- A reinstall of the portable plugin restarted only one of its three functions; the others timed out until kuiperd restarted.
- Default rules drop rows under load (buffer full); a benchmark must set `disableBufferFullDiscard`.

**Not covered.** mobilenet (fixed shapes, possible), the other cases, eKuiper's external functions (gRPC/REST services) and WASM plugins, parallelism above 1, CPU time.
