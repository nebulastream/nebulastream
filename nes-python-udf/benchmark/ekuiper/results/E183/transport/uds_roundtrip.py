"""Plain Unix stream socket round trip between two processes, same message size as pingpong.py."""
import os, resource, socket, sys, time
path = "/tmp/uds_bench_%s.sock" % sys.argv[2]
n = 20000
msg = b"x" * 140
if sys.argv[1] == "server":
    if os.path.exists(path): os.remove(path)
    s = socket.socket(socket.AF_UNIX); s.bind(path); s.listen(1); c, _ = s.accept()
    for _ in range(n + 100):
        c.sendall(c.recv(4096))
else:
    time.sleep(0.5)
    s = socket.socket(socket.AF_UNIX); s.connect(path)
    for _ in range(100):
        s.sendall(msg); s.recv(4096)
    r0 = resource.getrusage(resource.RUSAGE_SELF); t = time.perf_counter()
    for _ in range(n):
        s.sendall(msg); s.recv(4096)
    print(f"{sys.argv[3]}: {(time.perf_counter() - t) / n * 1e6:.1f} us per round trip, client context switches per round trip: {(resource.getrusage(resource.RUSAGE_SELF).ru_nvcsw - r0.ru_nvcsw + resource.getrusage(resource.RUSAGE_SELF).ru_nivcsw - r0.ru_nivcsw) / n:.1f}, threads {len(os.listdir('/proc/self/task'))}")
