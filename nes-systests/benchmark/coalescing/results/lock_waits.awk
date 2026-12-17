# Reads `perf script -F comm,event,ip,sym` and counts, for WorkerThread samples, how many lie in pthread_mutex_lock
# and which function called it.
BEGIN { RS = "" }
{
    split($0, l, "\n"); split(l[1], h, " ")
    if (h[1] !~ /^WorkerThread/) next
    ev = (l[1] ~ /context-switches/) ? "cs" : "cyc"
    tot[ev]++
    for (i = 2; i <= length(l); i++) {
        if (l[i] ~ /pthread_mutex_lock/) {
            c = "?"
            for (j = i + 1; j <= length(l); j++) if (l[j] !~ /pthread_mutex|lll_|futex|\[unknown\]/) { c = l[j]; break }
            sub(/^[ \t]*[0-9a-f]+ /, "", c)
            callers[ev "\t" substr(c, 1, 150)]++
            lock[ev]++
            break
        }
    }
}
END {
    for (e in tot) printf "%s: worker samples=%d in pthread_mutex_lock=%d (%.1f%%)\n", e, tot[e], lock[e], 100 * lock[e] / tot[e]
    for (k in callers) if (callers[k] > 20) printf "  %6d  %s\n", callers[k], k
}
