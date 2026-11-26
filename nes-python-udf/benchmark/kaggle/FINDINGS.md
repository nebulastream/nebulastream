# Kaggle NFL helmet assignment in NES: findings

Running log of the work in PLAN.md. Data and outputs are in `/data-ssd/lukas/kaggle-nfl/`.

## K_mat's single-model pipeline as reference (2026-11-26)

`uv run kmat_reference.py 57583_000082 Endzone` (TensorFlow 2.10 CPU, Python 3.9, his notebook code unchanged,
`ENSEMBLE = False`: base detector + EfficientNetV2-S detector, map model, team model).

| Video | Frames | Time | Score (impacts ×1000) | Score (unweighted) |
|---|---|---|---|---|
| 57583_000082 Endzone | 472 | 1115 s (2.4 s/frame, 128-core machine, TF CPU) | 0.9897 | 0.9667 |

Scored with `score_submission.py` (the competition's NFLAssignmentScorer, unchanged). K_mat may have trained on the
training plays; check before reading the score as a test score.

## M1: tracking positions per frame (2026-11-26)

Query: `gen_m1_test.py` (per video), UDFs: `udfs/kaggle_udfs.py`, reference: `reference_alignment.py` (notebook cells 3
and 4 unchanged, pandas 1.3.5). The systest compares every (frame, player, x_mm, y_mm) exactly.

Findings while getting there:

- **Per player, not per step.** The notebook interpolates each player between that player's own tracking rows. A first
  version packed all players of a tracking step together and lost players whose rows end early or whose timestamps
  differ (play 57584_000336). The query now builds segments per player (self-ASOF join on a (play, player) key) and
  joins each (frame, player) with the segment that starts at or before the frame.
- **After the last row** the notebook keeps the last position (its next row is a copy, one frame later); the UDF does
  the same (play 57684_001985).
- **Windows on wall-clock time can split a play** (play 57682_002630 crosses 19:00 UTC; a 1-hour tumbling window put each
  player into two windows). Grouping on the frame axis avoids it.
- NES fixes found: aggregate UDFs with two arguments of the same type failed in compiled mode (Nautilus trace point
  collision, 7da2b49bee); `time` was a reserved word after the ASOF port (622bfee10e).

**Result: all 120 training videos (60 plays × 2 views) match exactly**, 1147102 (frame, player) positions, in compiled mode
(systest, 8 processes in parallel, each video one file).
