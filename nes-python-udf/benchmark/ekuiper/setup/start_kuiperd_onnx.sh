#!/bin/sh
# Starts the patched eKuiper 2.4.5 (ONNX path and threads from the environment) on CPUs 8-15 with private ports (REST 19081) and the venv with the eKuiper Python SDK.
cd /data-ssd/lukas/ekuiper/kuiper-onnx || exit 1
ONNXRUNTIME_LIB=/data-ssd/lukas/ekuiper/dl/ort/onnxruntime-linux-x64-1.32.0/lib/libonnxruntime.so.1.32.0 ONNXRUNTIME_THREADS=${ONNXRUNTIME_THREADS:-1} KUIPER__PORTABLE__PYTHONBIN=/data-ssd/lukas/ekuiper/venv/bin/python KUIPER__BASIC__RESTPORT=19081 KUIPER__BASIC__PORT=30498 \
KUIPER__BASIC__PROMETHEUSPORT=30499 KUIPER__BASIC__PPROFPORT=16060 KUIPER__SOURCE__HTTP__HTTPSERVERPORT=20081 \
  taskset -c 8-15 nohup bin/kuiperd > log/stdout.log 2>&1 &
echo $! > /data-ssd/lukas/ekuiper/kuiperd.pid
for i in $(seq 40); do curl -s localhost:19081 >/dev/null && exit 0; sleep 0.5; done
exit 1
