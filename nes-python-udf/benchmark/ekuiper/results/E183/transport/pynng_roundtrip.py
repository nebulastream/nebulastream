import os
import resource
"""pynng REQ/REP round trip between two processes, as eKuiper's function channel (one message each way)."""
import sys, time, pynng, os
url = "ipc:///tmp/pp_bench_%s.ipc" % sys.argv[2]
n = 20000
msg = b'{"func":"Exec","arg":["{\\"pclass\\": 3, \\"sex\\": \\"male\\", \\"age\\": 38.0}","{\\"ruleId\\":\\"a\\",\\"opId\\":\\"b\\",\\"instanceId\\":0,\\"funcId\\":0}"]}'
if sys.argv[1] == "server":
    with pynng.Rep0(listen=url) as s:
        for _ in range(n + 100):
            s.send(s.recv())
else:
    time.sleep(0.5)
    with pynng.Req0(dial=url) as s:
        for _ in range(100):
            s.send(msg); s.recv()
        r0 = resource.getrusage(resource.RUSAGE_SELF); t = time.perf_counter()
        for _ in range(n):
            s.send(msg); s.recv()
        print(f"{sys.argv[3]}: {(time.perf_counter() - t) / n * 1e6:.1f} us per round trip, client context switches per round trip: {(resource.getrusage(resource.RUSAGE_SELF).ru_nvcsw - r0.ru_nvcsw + resource.getrusage(resource.RUSAGE_SELF).ru_nivcsw - r0.ru_nivcsw) / n:.1f}, threads {len(os.listdir('/proc/self/task'))}")
