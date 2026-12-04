# /// script
# dependencies = ["numpy"]
# ///
# E168: what a window setting costs, from the measured means of E167 and E168: the fit of a slice takes time in proportion to its frames, and the query keeps
# (time of a fit) / (time between slices) threads busy with it. Predicts the latency per frame and the CPUs of other settings S:W:H. Usage: model.py S:W:H ...
import sys
import numpy as np
FPS = 59.94
MEASURED = [(120, 30, 0, 6.03, 5.7, 7.24), (60, 30, 0, 4.03, 6.6, 4.74), (60, 10, 0, 3.21, 5.8, 3.92), (30, 30, 0, 3.13, 8.9, 3.63), (30, 10, 0, 2.20, 6.7, 2.67),
            (30, 10, 0, 2.47, 6.7, 2.93), (30, 30, 0, 3.49, 8.4, 3.97), (30, 10, 1, 2.46, 6.7, 3.43), (15, 10, 0, 1.72, 8.5, 2.07)]
m = np.array(MEASURED); one = np.ones(len(m))
fit = np.linalg.lstsq(np.stack([m[:, 0] + m[:, 1], one], 1), m[:, 3], rcond=None)[0]
use = np.linalg.lstsq(np.stack([m[:, 3] * FPS / m[:, 0], one], 1), m[:, 4], rcond=None)[0]


def predict(s, w, h):
    t = fit[0] * (s + w) + fit[1]
    return t, t + .22 + ((s - 1) / 2 + h * s) / FPS, use[0] * t * FPS / s + use[1]


print(f"fit: {fit[0] * 1e3:.0f} ms per frame + {fit[1]:.2f} s; CPUs: {use[0]:.2f} per busy thread + {use[1]:.1f}")
for s, w, h, t, c, l in MEASURED: p = predict(s, w, h); print(f"{s}:{w}:{h} measured {l:.2f} s {c} CPUs, model {p[1]:.2f} s {p[2]:.1f} CPUs")
for a in sys.argv[1:]: p = predict(*(int(x) for x in a.split(":"))); print(f"{a} model: fit {p[0]:.2f} s, latency per frame {p[1]:.2f} s, {p[2]:.1f} CPUs")
