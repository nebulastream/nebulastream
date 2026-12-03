# E164: the NumPy version out of process with the new shared memory and the split layout, sockets and INLINE with the same build
cd /data-ssd/lukas/kaggle-nfl
run() { n=$1; shift; echo "== $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; timeout 1800 /tmp/claude-2545/mode.sh $n "$@" 2>&1 | tail -1; echo "   $(tail -2 m5/results/samples_$n.csv | head -1)"; grep -h "the query failed\|could not run" -A2 m4/m5_$n/stitched_all/systest.log | cut -c1-500 | head -3; }
SHM="--worker.python_udf.process_protocol=SHARED_MEMORY_ZERO_COPY --optimizer.udf_process_layout=HYBRID"
THREADS=16 run E164_24_npshm_w16_r1 NUMPY_OOP stitched_24 $SHM
THREADS=8 run E164_24_npshm_w8 NUMPY_OOP stitched_24 $SHM
THREADS=32 run E164_24_npshm_w32_r1 NUMPY_OOP stitched_24 $SHM
THREADS=16 run E164_24_npoop_w16 NUMPY_OOP stitched_24
THREADS=32 run E164_24_inline INLINE stitched_24
THREADS=16 run E164_24_npshm_w16_r2 NUMPY_OOP stitched_24 $SHM
THREADS=32 run E164_24_npshm_w32_r2 NUMPY_OOP stitched_24 $SHM
