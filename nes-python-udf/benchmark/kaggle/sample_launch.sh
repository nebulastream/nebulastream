#!/bin/bash
# Samples the launch thread of the running NES worker: CPU seconds per second (launch_cpu.csv), and every 120 s a 10 s perf record.
D=$1
until P=$(pgrep -f "[n]es-systests/systest/systest -t"); do sleep 1; done
until TID=$(ps -L -o tid=,comm= -p $P | awk '$2=="InferenceLaunch"{print $1}') && [ -n "$TID" ]; do sleep 1; kill -0 $P 2>/dev/null || exit 0; done
HZ=$(getconf CLK_TCK); echo "time,launch_cpu" > $D/launch_cpu.csv
last=$(awk '{print $14+$15}' /proc/$P/task/$TID/stat); n=0
while kill -0 $P 2>/dev/null; do
  sleep 1
  now=$(awk '{print $14+$15}' /proc/$P/task/$TID/stat 2>/dev/null) || break
  echo "$(date +%s.%N),$(echo "($now-$last)/$HZ" | bc -l)" >> $D/launch_cpu.csv; last=$now; n=$((n+1))
  if [ $((n % 120)) -eq 60 ]; then perf record -F 499 -g -t $TID -o $D/launch_$n.perf.data -- sleep 10 >/dev/null 2>&1 & fi
done
