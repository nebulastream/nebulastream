# ML suite: findings

Results of `run.sh` (codon_diff, Codon with PYTHON_COMPAT, against the CPython of `env.sh`). The case NOTES.md files have
the details per model.

## E125, 2026-11-25: None-default parameters (Codon fork branch nes-none-default, NES claude/cow-module-state)

`results/E125-ml-codon.jsonl`. Port: 18 ok, 1 diff, 3 reject (E121: 15, 1, 6). New ok: text_sst2, text_minilm and
text_ner port_pre (the BERT tokenizer, unchanged library code). text_ner port_post compiles and stops at
`cnp_exp_float32` (NES runtime). The Codon fork changes, all for Python files only:
- a parameter whose default is None and that the function rebinds becomes a new variable (`if p is None: p = []`);
- narrowing: after `if x is None: <block that leaves>`, and in `if x is not None:`, x is not Optional;
- a value of another type is never in a `Set`, `Dict` or `List` whose element type is NoneType (an empty container that
  no use typed); the union of such a set with another set is a set of the other type;
- `x is y` is False when x is always None and y is never None (`strip_accents is not False`);
- `dict(d, k=v)` on a record and on a Dict.

Open in the same code: an `if` expression whose branches are `Set[str]` and `Set[NoneType]` (repro
`min_none_default_rebind.py`). Found on the way, also in the fork before these changes: `"!" if x is None else "?"`
after `x = None` does not compile (string literals as branches of an `if` expression whose condition is static).

E126 (fork cd340bf on nes-none-default): fixed. In Python files, the value of an `if` expression with a static condition
is an ordinary value, and an earlier pass does not assume a static int kind for it. New repro `min_static_if_expr.py`
is ok. Regression `results/E126-*.jsonl`: no other status change against E125. UDF systests: 386 pass in INTERPRETER
and COMPILER modes, 5 environment failures as before. The `Set[str]`/`Set[NoneType]` case stays open: a conversion
would copy the set and so lose Python's aliasing.

## E121, 2026-11-24: baseline (Codon fork 8238808, NES 5cc6892bce plus the uncommitted suite)

11 models, 44 UDFs. `results/E121-ml-codon.jsonl`.

| case | verbatim_pre | verbatim_post | port_pre | port_post |
|---|---|---|---|---|
| text_sst2 (DistilBERT SST-2) | reject | reject | reject | ok |
| text_minilm (all-MiniLM-L6-v2) | reject | reject | reject | ok (1 `NES:`) |
| text_ner (bert-base-NER) | reject | reject | reject | reject |
| text_twitter_roberta | reject | reject | reject | ok |
| vision_vit (ViT-base) | reject | reject | ok (1 `NES:` in lib) | ok |
| vision_mobilenet (timm MobileNetV3) | reject | reject | diff | ok |
| vision_yolos (YOLOS-tiny) | reject | reject | ok | ok (2 `NES:`) |
| audio_ast (AST AudioSet) | reject | reject | reject | ok |
| audio_wav2vec2 (wav2vec2-base-960h) | reject | reject | ok (1 `NES:`) | ok |
| tabular_titanic (sklearn LogisticRegression) | reject | reject | ok (2 `NES:`) | ok |
| tabular_adult (sklearn HistGradientBoosting) | reject | reject | ok (2 `NES:`) | ok (1 `NES:`) |

Verbatim: 0 of 22. Port: 15 ok, 1 diff, 6 reject. In CPython, every port agrees with its verbatim level, and every
pre + ONNX + verbatim post agrees with the official pipeline (except where the fixed input shape changes the model input:
YOLOS 7 of 9, Adult 16 of 17 because hummingbird routes missing values differently).

### The verbatim level

The published code imports torch, transformers, PIL, timm, sklearn, joblib or pandas. None of them exists for Codon, so
every verbatim UDF is rejected at the import. The pre- and post-processing that these libraries do is small, though:
- tokenizers: transformers' slow BERT tokenizer (still shipped as `tokenization_bert_legacy.py`) and OpenAI's GPT-2
  `encoder.py` are plain Python and give bit-exact token ids;
- image transforms: Pillow's resampling has no Python version; `lib/pil_resample.py` (86 lines, a translation of
  `Resample.c`) is bit-exact against PIL;
- audio features: transformers' `audio_utils` (numpy) gives bit-exact log-mel features;
- tabular: the fitted parameters of the sklearn transformers fit in a generated module.

### Gaps, by owner

NES runtime (not Codon's compiler):
- Module-level state that a row fills (a cache `self.cache[token] = word`, also `@lru_cache`) holds memory of the
  per-row scratch region. Later rows read garbage or crash (SIGSEGV seen in the GPT-2 BPE cache). Silent and serious.
- numpy kernels that are not in the UDF ABI: `cnp_exp/log_float32/64` (np.exp/np.log on an array variable), float64
  BLAS (`cblas_ddot/dgemm/dgemv/dsyrk` for np.dot), `hypotf`. Codon computes them correctly (bit-equal with loops).
- `print` and `warnings.warn` (stdio) are not in the ABI.

Codon (fork) typing, in copied library code mostly:
- a parameter with default None that the function rebinds (`if p is None: p = []`): 4 UDFs (BERT tokenizer); with it,
  `set(p) if p else ...` and `p is not False` on a None-only value. Fixed in E125;
- Optional parameters not narrowed after `if x is None`, union annotations (`float | np.ndarray`, `str | np.dtype`),
  `np.dtype` as an annotation: 12 sites in `audio_utils`;
- variables that change type (complex -> float arrays; `None` then str in a list); `{}` filled by a later method;
- a tuple of unknown length as a dict key (`tuple(s.split())`); `list.index(x, start)`; `dict.get(k, float('inf'))` on
  an int dict; `np.pad` with a list of tuples; a choice between two functions (`np.fft.rfft if a else np.fft.fft`);
  `dict(d, k=v)` on a record; no `regex` module (`\p{L}`); no `warnings` module.

Codon semantics (wrong or different results):
- a JSON null from `json.loads` is never `is None` / `== None` (no compile error; missing values become "None");
- `round(x)` rounds half away from zero and returns a float (CPython: half to even, int): the mobilenet diff;
- `np.abs(complex, dtype=np.float64)` returns the absolute value of the real part;
- float32 `ndarray.var()` is off by 1e-5 relative; numpy float32 scalar with Python float (`>`, `+`) does not compile;
  `ndarray.tolist()` of float32 keeps float32 items, which `json.dumps` rejects.

Model side (`MODEL_INFERENCE`):
- one float32 tensor in and out: text models take int64 ids and a mask, YOLOS gives two outputs, MiniLM's pooling needs
  the mask after the model; each needs a wrapper module at export;
- fixed shapes: YOLOS and wav2vec2 need a chosen input size (changes YOLOS's results on 2 of 9 images);
- OpenVINO does not convert `ai.onnx.ml` operators (`LinearClassifier`, `TreeEnsembleClassifier`): sklearn models need a
  hand-built Gemm+Softmax graph or hummingbird-ml.

Speed (port_pre in Codon, per row): ViT 56 ms, MobileNet 103 ms, YOLOS 212 ms (pure-Python resampling).
