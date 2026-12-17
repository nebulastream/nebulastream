# Reads `perf script -F comm,event,ip,sym` and attributes WorkerThread samples per event:
# execution (stack has WorkTask), coalescer (RangeCoalescer), coalescer lock waits, other lock waits by cause.
BEGIN { RS = "" }
{
    if ($1 !~ /^WorkerThread/) next
    ev = ($0 ~ /context-switches/) ? "cs " : "cyc"
    tot[ev]++
    if ($0 ~ /WorkTask/) work[ev]++
    if ($0 ~ /RangeCoalescer/) coal[ev]++
    if ($0 ~ /RangeCoalescer::(offer|onTimer|flushAll)/ && $0 ~ /lll_lock_wait/) coalwait[ev]++
    if ($0 ~ /lll_lock_wait/) {
        cause = ($0 ~ /RangeCoalescer/) ? "coalescer" : ($0 ~ /CompiledExecutablePipelineStage::start/) ? "pipeline compile" : ($0 ~ /__cxa_thread_atexit/) ? "thread_local registration (other)" : "other"
        wait[ev "\t" cause]++
    }
}
END {
    for (e in tot) printf "%s worker samples=%d  in WorkTask=%.1f%%  in RangeCoalescer=%.2f%%  waiting on coalescer mutex=%.2f%%\n", e, tot[e], 100 * work[e] / tot[e], 100 * coal[e] / tot[e], 100 * coalwait[e] / tot[e]
    for (k in wait) { split(k, p, "\t"); printf "    %s lock waits, %s: %.1f%%\n", p[1], p[2], 100 * wait[k] / tot[p[1]] }
}
