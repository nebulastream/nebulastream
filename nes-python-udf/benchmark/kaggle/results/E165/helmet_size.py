# /// script
# dependencies = ["pandas"]
# ///
# E165: the size of the second-stage image per video (stage2_hw in kaggle_detection.py: 720 x 1280 scaled by 25 / mean helmet size), from the labels
import sys, pandas as pd
L = pd.read_csv(sys.argv[1]); S = pd.read_csv(sys.argv[2], header=None, names=["seg", "play", "view", "key", "first", "frames"])
L["size"] = (L.width * L.height) ** .5
L["video"] = L.video_frame.str.rsplit("_", n=1).str[0]
size = L.groupby("video")["size"].mean()
for r in S.itertuples():
    s = size[f"{r.play}_{r.view}"]; print(f"frames {r.first:6d} {r.play} {r.view:9} helmet {s:5.1f} px  second image {(25 / s) ** 2 * .9216:5.2f} million pixels")
