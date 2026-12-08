## E181: ML suite (port level) in NES and PyFlink (2026-12-08)

**Index row.** E181 | 2026-12-08 | 4 ML cases (tabular_titanic, text_sst2, text_minilm, vision_mobilenet), port level, pre / post / pre + model + post, NES INLINE and IN_PROCESS against PyFlink thread and process mode, the model in OpenVINO on one thread in both: Flink thread = NES IN_PROCESS within about 15 % for pre and post; end to end the model dominates (text 22-40 ms, all four variants within 15 %), except titanic (tiny model: NES INLINE 0.016 ms, IN_PROCESS 0.056, Flink 0.17-0.22) and mobilenet (Codon resizing: INLINE 14.5 ms against 24-25). First Flink e2e run INVALID (OpenVINO on 8 threads), run again | 663a0cc115, 2ececa2c30 | ml_time_per_row.png

**Question.** Can the ML suite run in Flink, and how does Flink compare with NES on the pre- and post-processing UDFs and end to end?

**Setup.**
- Cases: tabular_titanic, text_sst2, text_minilm, vision_mobilenet. Port level only (plain Python and numpy; the verbatim level needs torch, transformers and sklearn in the Flink venv).
- NES: `ml/e2e_bench.py` (663a0cc115, build of 13f529ddce plus test-only changes), as in E134: systest benchmark mode, one worker thread, Void sink, single-node topology, venv /data-ssd/lukas/nes-ml-venv-314 (CPython 3.14, numpy 2.5.5). `MODEL_INFERENCE` runs OpenVINO 2025.3, built with THREADING=SEQ (one thread per inference), hints ACCURACY and LATENCY.
- Flink: `flink/ml_flink.py` and `flink/ml_flink_udf.py`, PyFlink 2.3.0, Python 3.12, numpy 2.1.3, venv /data-ssd/lukas/flink-ml/venv (apache-flink 2.3.0, openvino 2025.3.0). Parallelism 1, blackhole sink, best of 2 rounds, thread and process mode. Flink has no MODEL_INFERENCE: in the e2e shape one Python UDF runs pre, the model (OpenVINO 2025.3, the NES hints and INFERENCE_NUM_THREADS=1) and post. Arguments of kind BYTES (post inputs) are base64 text, decoded in the UDF (Flink's FROM_BASE64 returns STRING); text goes through FROM_BASE64 in both systems.
- Time per row in both systems: (large - small) / (rows large - rows small), the large source sized to about 3 s.
- Check: the Flink results are equal to direct calls of the UDFs in both modes (all rows of all 12 case-shapes); the e2e results give the labels of the suite's ONNX reference, largest score difference 1.3e-4 (mobilenet).
- All runs on CPUs 8-15 (`results/E181/run_all.sh flink|nes`). Repeats (`repeat.jsonl`, 2 each, --seconds 8): Flink mobilenet pre (both modes) and sst2 e2e (both modes); the chart averages them in.

**INVALID: the first Flink e2e run (found 2026-12-08, same day).** The OpenVINO wheel uses TBB and all 8 CPUs per inference; NES's build uses one thread. Flink e2e was 3x faster for the text models (sst2 12.9 against 40 ms). Its records are in `flink_e2e_INVALID_multithreaded_openvino.jsonl`, logs `flink_*_run1.log`. 2ececa2c30 sets one inference thread; the e2e shape ran again (`SHAPES=e2e run_all.sh flink`). The values below are from the second run.

**Result** (ms per row; Flink pre/post: 663a0cc115, e2e: 2ececa2c30):

| Case | Shape | NES INLINE | NES IN_PROCESS | Flink thread | Flink process |
|---|---|---|---|---|---|
| tabular_titanic | pre | 0.0027 | 0.012 | 0.016 | 0.021 |
| text_sst2 | pre | 0.039 | 0.20 | 0.18 | 0.18 |
| text_minilm | pre | 0.087 | 0.44 | 0.43 | 0.40 |
| vision_mobilenet | pre | 9.3 | 19.7 | 25.0 (22.2-27.6) | 26.0 (22.8-30.3) |
| tabular_titanic | post | 0.0014 | 0.012 | 0.014 | 0.021 |
| text_sst2 | post | 0.0012 | 0.021 | 0.023 | 0.043 |
| text_minilm | post | 0.51 | 0.98 | 0.91 | 0.93 |
| vision_mobilenet | post | 0.12 | 0.14 | 0.12 | 0.15 |
| tabular_titanic | e2e | 0.016 | 0.056 | 0.22 | 0.17 |
| text_sst2 | e2e | 39.7 | 40.2 | 37.1 (36.7-37.5) | 35.1 (34.2-36.8) |
| text_minilm | e2e | 21.8 | 23.6 | 24.7 | 22.5 |
| vision_mobilenet | e2e | 14.5 | 24.2 | 24.9 | 25.3 |

- All four port cases run in Flink without changes to the UDF code.
- pre and post: Flink thread mode costs as much as NES IN_PROCESS (0.8-1.3x), as for the UDFBench UDFs (E178): the same CPython work per row. Process mode adds about 0.01-0.02 ms per row; this shows only for the short UDFs (titanic, sst2 post 2x). NES INLINE is 2-17x faster than both for text and tabular, 2.7x for the mobilenet resizing.
- End to end, the model dominates for text (22-40 ms per row): all four variants within 15 %; Flink is not slower.
- titanic: the model is tiny; NES INLINE 0.016 ms against Flink 0.17-0.22 ms (11-14x), NES IN_PROCESS 0.056 ms (3-4x). Flink pays the Python call into OpenVINO; NES runs the model natively between the UDFs.
- mobilenet: Codon's resizing makes NES INLINE 1.7x faster end to end (14.5 against 24-25 ms); IN_PROCESS and Flink are equal.
- The mobilenet pre spreads by 20 % between rounds in Flink (concurrent work on the machine); the NES values are single runs.

**Not covered.** The verbatim level (torch, transformers, PIL, sklearn in Flink), the other 7 cases, NES OUT_OF_PROCESS, Pandas UDFs, the numpy version difference (2.5.5 in NES, 2.1.3 in Flink), CPU time, parallelism above 1.
