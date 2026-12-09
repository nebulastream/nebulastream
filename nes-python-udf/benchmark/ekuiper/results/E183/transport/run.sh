#!/bin/sh
# E183 transport: round trip of one ~140-byte message between two Python processes (server CPU 9, client CPU 10),
# pynng REQ/REP (eKuiper's function channel) against a plain Unix stream socket. Venv: /data-ssd/lukas/ekuiper/venv (pynng 0.8.1).
HERE=$(cd "$(dirname "$0")" && pwd)
PY=/data-ssd/lukas/ekuiper/venv/bin/python
for f in pynng_roundtrip uds_roundtrip; do
  taskset -c 9 $PY "$HERE/$f.py" server "$f$$" & taskset -c 10 $PY "$HERE/$f.py" client "$f$$" "$f"; wait
done
