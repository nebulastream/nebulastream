# eKuiper setup (E183)

All in /data-ssd/lukas/ekuiper, no system install.

1. eKuiper 2.4.5 release `kuiper-2.4.5-linux-amd64.tar.gz` (sha256 2c438c31...). The `-full` build needs libzmq.so.5, which the machine does not have.
2. Python venv for the portable plugin: `uv venv --python 3.12 venv`, then `uv pip install pynng numpy==2.1.3 <ekuiper source>/sdk/python`.
3. ONNX: the `onnx` function is a Go plugin that loads onnxruntime from the fixed path /usr/local/onnx/lib (root needed).
   `ekuiper-2.4.5-onnx-env.patch` (on tag v2.4.5) takes the library from ONNXRUNTIME_LIB and the threads from
   ONNXRUNTIME_THREADS (default: onnxruntime's, all cores). kuiperd and `onnx@2.4.5.so` built with Go 1.25.4
   (as the release), see the commands below. onnxruntime 1.32.0 from GitHub (`onnxruntime-linux-x64-1.32.0.tgz`): the
   bundled 1.17.1 and 1.30.1 do not load the suite's models (ONNX IR version 14).
   - `go build -trimpath -ldflags="-s -w -X github.com/lf-edge/ekuiper/v2/cmd.Version=2.4.5-onnxpatch -X github.com/lf-edge/ekuiper/v2/cmd.LoadFileType=relative" -o kuiperd cmd/kuiperd/main.go`
   - `go build -trimpath --buildmode=plugin -tags plugins -o onnx@2.4.5.so extensions/functions/onnx/onnx.go`
   - kuiper-onnx/: the release folder, with this kuiperd, `plugins/functions/onnx@2.4.5.so`,
     `etc/functions/onnx.json`, and the model as `data/uploads/titanic.onnx`.
4. `start_kuiperd_onnx.sh` starts it on CPUs 8-15, REST on port 19081, ONNXRUNTIME_THREADS=1 (as NES: one thread).

Limits found:
- eKuiper drops rows when an operator buffer is full (default). The harness sets the rule option `disableBufferFullDiscard`.
- A reinstall of the portable plugin restarted only one function of the plugin; the others timed out until a kuiperd restart.
- onnx(): fixed input shapes only, and the first input and output must have the same element type. The text
  models (int64 inputs, dynamic shapes, float outputs) do not run; titanic and mobilenet can.
