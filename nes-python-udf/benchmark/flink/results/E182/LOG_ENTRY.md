## E182: where the time of pre + model + post goes, ML suite in NES and PyFlink (2026-12-08)

**Index row.** E182 | 2026-12-08 | Breakdown of E181's e2e time into pre, model and post (4 ML cases, port level, quiet CPUs): text models are 88-100 % model in every variant; mobilenet is 17-29 % model (the resizing dominates); titanic: the model call costs 0.013-0.025 ms in NES (MODEL_INFERENCE, native) against 0.21-0.23 ms in Flink (OpenVINO through Python), so Flink is 5-18x slower there | 5179b2f3f3 | ml_breakdown.png

**Question.** How much of E181's end-to-end time per row is the model, and how much the pre and post UDFs?

**Setup.**
- As E181, at 5179b2f3f3, with two changes: (1) the sources of both harnesses hold whole multiples of the input rows, so that the rows of large minus small contain each input equally often (the inputs differ in cost: text length); (2) `ml_flink.py --profile`: the Flink UDF times pre, model and post with perf_counter_ns inside the e2e run; per stage, as the total: (large - small) / (rows large - rows small) of the best round.
- NES has no timer inside the query: model = e2e - pre - post, with pre and post from their own queries of the same run.
- `results/E182/run_all.sh`: each block starts after CPUs 8-15 were less than 10 % busy for 60 s (`wait_quiet.py`): Flink thread e2e, Flink process e2e, NES `e2e_bench.py` all shapes. Load average at the end 1.6.
- Earlier attempt (E181, same day): pre, post and the model alone measured separately (`E181/model_only.py`), under changing load (another session's Bazel build, load average 180). The parts did not add up (sst2 Flink: model alone 42.2 ms, e2e 35-38 ms). The first model-only run is INVALID (`E181/model_only_INVALID_loaded.jsonl`); the quiet repeats of E181 (E181b, E181c, `E181/breakdown_flink.jsonl`, `E181/model_only.jsonl`) agree with E182 within 10 % except NES sst2 IN_PROCESS port e2e 57.1 ms in E181b (40.2, 41.4 and 41.0 in the other runs).

**Result** (ms per row; share of the model in e2e):

| Case | Variant | e2e | pre | model | post | rest |
|---|---|---|---|---|---|---|
| tabular_titanic | NES INLINE | 0.016 | 0.0023 | 0.013 (78 %) | 0.0013 | |
| | NES IN_PROCESS | 0.049 | 0.012 | 0.025 (51 %) | 0.012 | |
| | Flink thread | 0.22 | 0.020 | 0.21 (95 %) | 0.022 | -0.03 |
| | Flink process | 0.30 | 0.019 | 0.23 (76 %) | 0.021 | 0.03 |
| text_sst2 | NES INLINE | 40.4 | 0.039 | 40.4 (100 %) | 0.001 | |
| | NES IN_PROCESS | 41.0 | 0.20 | 40.8 (99 %) | 0.020 | |
| | Flink thread | 43.6 | 0.27 | 43.2 (99 %) | 0.17 | -0.1 |
| | Flink process | 45.4 | 0.25 | 41.9 (92 %) | 0.18 | 3.1 |
| text_minilm | NES INLINE | 22.1 | 0.088 | 21.5 (97 %) | 0.51 | |
| | NES IN_PROCESS | 23.6 | 0.43 | 22.2 (94 %) | 0.99 | |
| | Flink thread | 23.6 | 0.50 | 22.7 (96 %) | 0.68 | -0.2 |
| | Flink process | 26.1 | 0.60 | 23.0 (88 %) | 0.67 | 1.8 |
| vision_mobilenet | NES INLINE | 15.5 | 10.9 | 4.5 (29 %) | 0.12 | |
| | NES IN_PROCESS | 28.5 | 20.0 | 8.4 (29 %) | 0.14 | |
| | Flink thread | 25.4 | 21.1 | 4.6 (18 %) | 0.31 | -0.6 |
| | Flink process | 27.5 | 22.5 | 4.8 (17 %) | 0.32 | 0.0 |

- Text models: the model is 88-100 % of the time in all four variants; the same model costs 40.4-43.2 ms (sst2) and 21.5-23.0 ms (minilm) in NES and Flink. Pre and post together are below 1.6 ms.
- Process mode adds a rest of 1.8-3.1 ms per row for the text models (the transfer of the row to the Python worker and back, outside the UDF); thread mode has none (within ±0.2 ms).
- mobilenet: the resizing in pre is 71-83 % of the time. NES IN_PROCESS model 8.4 ms is a difference of three queries; INLINE and Flink give 4.5-4.8 ms. The difference is not explained; E181 and E181b gave 24.2 and 28.7 ms e2e for this variant.
- titanic: the model is tiny. Its call costs 0.013 ms (INLINE) and 0.025 ms (IN_PROCESS) in NES, 0.21-0.23 ms in Flink, where each row goes through OpenVINO's Python API (input dict, tensor wrappers, result dict). This is most of the 5-18x between NES and Flink end to end.
- Flink thread's rest is slightly negative (-0.03 to -0.6 ms): the stage timers and the job time have different noise; the chart then shows bars a little above the e2e label.

**Not covered.** A timer for MODEL_INFERENCE inside NES (the NES model times are differences), the verbatim level, the other 7 cases, batched inference in Flink (several rows per OpenVINO call).
