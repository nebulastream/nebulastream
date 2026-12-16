# E196 Codon compile survey of the UDF inventory (2026-12-14)

Compile only, nothing runs: every UDF of the UDF inventory (udf_inventory.csv of /data-ssd/lukas/udf-inventory/build_inventory.py,
1230 rows, 977 with code in the repository) compiled with Codon by nes-python-udf-runner on an empty input, and the
reason of each failed compile sorted into classes.

- Commit of the harness: branch claude/codon-compile-survey (codon_compile_survey.py, classify_compile_survey.py,
  plot_compile_survey.py). Binary: nes-python-udf-runner of the perf-eval worktree build
  cmake-build-relwithdebinfo-libstdcxx-none (sources 68de9df148), Codon fork ls-1801/codon 573b23c.
- Command: `taskset -c 8-15 codon_compile_survey.py --inventory udf_inventory.csv --build <perf-eval build>
  --extra-import-path nes-python-udf/benchmark/ml/=<perf-eval>/nes-python-udf/benchmark/ml/generated --jobs 6
  --timeout 300`; numerics again after the --arg order fix (ad21e477b8) with `--only '^numerics:'`.
  PYTHON_COMPAT off, compile cache off, no library paths or overlays (the urllib trial set used CPython's library).
- Signatures: case headers (real, ML, synthetic, repros), the inventory (micro, UDFBench), CREATE FUNCTION ...
  ENTRYPOINT statements of .test files (systest, Kaggle), runner command lines of E83 (numerics).
- First committed as E195; renamed because another session took E195 in the shared log.
- Run 1 (22:12) is invalid: ML cases lost their import paths (missing prepare.py inputs files) and the numerics took
  their arguments in the wrong order. Fixed in 5d1afa8d51 and ad21e477b8.

Result: 977 UDFs, 764 compile, 174 do not, 17 aggregate/table functions not compiled (the runner compiles scalar UDFs
only), 22 without a signature (helpers, or declared only in generated tests).

| Class | UDFs | Details |
|---|---|---|
| Third-party library missing | 83 | transformers 26, PIL 9, shapely 7, pandas 4, joblib 4, scipy 3 (scipy.stats), rure 3, onnxruntime 3, h3, jellyfish, pyflink, pulsar, timm 2 each, 14 more with 1 |
| Static typing | 25 | json values of dynamic type (6), Optional/None-typed containers, user classes in sorted() without >=, overrides without annotations, generic base classes, lists as *args |
| Stdlib module missing | 21 | urllib.parse 9 (4 of them compiled in the urllib trial with CPython's library), tempfile 3, site 2, struct 2, binascii, argparse, xml.etree, difflib, csv |
| Stdlib function missing | 16 | datetime.strptime 3, format() 2, time.strptime/strftime, str.removeprefix/removesuffix, float.is_integer, dict.fromkeys(k), eval, typing.Iterator, datetime.timezone, os.environ[k]= |
| Syntax | 10 | `return a, b, *rest` in kaggle_numpy.py (the CPython-only NumPy variant) |
| torch/scipy shim incomplete | 7 | nes-codon-plugins: Tensor.T/.ndim, max(dim=), to(device=), nn.Identity, F.interpolate, scipy.constants |
| Vectorized pandas UDF | 4 | systest pandas_udfs (IN_PROCESS only) |
| Runtime C function not exported | 3 | seq_print_full (print to a file) 2, seq_str_ptr 1 |
| Framework name | 1 | PySpark Column |
| Import inside function | 1 | the module does not resolve, so NES cannot hoist it |
| Harness (not counted) | 3 | CHAR BYTES read as CHAR |

ML: all 56 port UDFs compile; 48 of 56 verbatim UDFs do not (41 third-party library, 6 shim, 1 typing).
Against the earlier Codon statuses: same outcome for all UDFs except the 4 urllib.parse UDFs (ok in the urllib trial).

Files: compile-survey.jsonl (one record per UDF), compile-survey-classes.csv, compile-survey-reasons.png.
