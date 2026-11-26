# ML suite: findings

Results of `run.sh` (codon_diff, Codon with PYTHON_COMPAT, against the CPython of `env.sh`). The case NOTES.md files have
the details per model.

## E148, 2026-11-26: text_zeroshot runs after the OpenVINO xbyak fix (NES ec0c4f1c62, OpenVINO port-version 3)

`e2e_bench.py`, `results/E148-ml-e2e.jsonl`. Cause of the E146 failure, found with Undo: oneDNN's SSE4.1 sgemm kernel
emits `prefetcht0(byte[...])`, which the system xbyak 7.28 of the vcpkg port rejects (`ERR_BAD_MEM_SIZE`, strict
operand size check). xbyak keeps the error per thread and nothing clears it, so every later JIT kernel on that worker
thread failed, here DeBERTa's i32 -> f32 reorder. E148 ran with `XBYAK_STRICT_CHECK_MEM_REG_SIZE=0` (ec0c4f1c62,
reverted). The final fix (ac466c9d24) is an xbyak overlay port that exempts only the eight prefetch mnemonics from the
check; E149 (`results/E149-ml-e2e.jsonl`, e2e only) confirms it: text_zeroshot 727 ms per row, inference tests pass.

- text_zeroshot end to end, INLINE port: 740 ms per row (E140, wrapper export with 5 padded pairs: 2951 ms), 4.0x.
- text_sst2 48 ms and text_qa 122 ms per row (E146: 44 and 104): no speed change from the fix, within run noise.
- A first attempt with one OpenVINO thread per inference (74a1617acb, reverted) hid the error: OpenVINO's single-stream
  path swallows the exception and keeps the task queued, and the next query ran it on a destroyed request (SIGSEGV).

## E147, 2026-11-26: ndarray.tobytes() returns bytes (NES 017d2eda7c, Codon fork b57f338)

`run.sh`, `results/E147-ml-codon.jsonl`. `bytes` and `bytearray` moved from the NES compat plugin into the fork's stdlib,
so stdlib numpy returns `bytes` from `tobytes()` and `len()` counts bytes (it counted UTF-8 code points before:
`repros/min_tobytes_len.py`). `np.frombuffer` takes str, bytes and bytearray. No status changes against E143: all port
files ok. The new rejects are verbatim files of the cases added since E143 (transformers, PIL, torch shim gaps).
Systests udf, inference and explain: 416 queries pass, the 6 known environment failures remain (Numba, test venvs).

## E146, 2026-11-26: end to end with stock model exports (NES 367d37ced6 and 972db55037, Codon fork ffa63fe)

`e2e_bench.py` with `model.json` per case, `results/E146-ml-e2e.jsonl`, chart `results/E146-ml-exports.png`
(`plot_exports.py`: INLINE port, the last record before E146 against E146). Setup as in E134. 14 cases use the model's
own tensors (int64 ids, masks, several outputs, dynamic sequence length) since NES 87544fa0d8. Groups 1, 2 and 4 ran on
367d37ced6. Group 3 (text_qa, text_zeroshot, vision_yolos) crashed in `e2e_bench.py` (legacy post arguments for a
`model.json` case) and ran again on 972db55037.

- Text models without padding are 2.3x to 6.3x faster end to end: text_qa 649 -> 104 ms per row, text_ner 426 -> 85,
  text_sst2 229 -> 44, text_langid 441 -> 109. The model call is most of the time, so INLINE and IN_PROCESS are close.
- vision_yolos does not change (1.0x): the input size is fixed in both exports.
- audio_wav2vec2 is 1.7x faster, but E140 ran before the base64 table and simdutf changes, so not all of the gain comes
  from the export.
- New cases, INLINE port: text_toxicity 72 ms, text_rerank 61, text_fillmask 106, audio_speaker 1297, vision_detr 2203.
- text_zeroshot fails in every variant in OpenVINO's CPU plugin: `Reorder node '/model/deberta/encoder/Sub_i32_f32_/
  model/deberta/encoder/Sign' could not create a primitive`. The UDFs compile. The DeBERTa stock export with a dynamic
  sequence length is not usable in NES yet.

## E134, 2026-11-26: end to end in NES queries, INLINE against IN_PROCESS (NES 31bfa85e0a, Codon fork 508544f)

`e2e_bench.py`, `results/E134-ml-e2e.jsonl`, chart `results/E134-ml-e2e.png` (`plot_e2e.py`). Systest benchmark mode,
single-node topology, one worker thread, Void sink. Query shapes: pre only, post only, pre + MODEL_INFERENCE + post
(`ASSERT_NOT_NULL(pre(...))` as the model input). Variants: INLINE (Codon, PYTHON_COMPAT) with the port, INLINE with the
published code where Codon compiles it (5 post UDFs, torch/scipy shims, labels as globals), IN_PROCESS (CPython 3.14 of
the bridge with the venv /data-ssd/lukas/nes-ml-venv-314: torch 2.15.0+cpu, transformers 5.24.1, timm 1.0.31,
scikit-learn 1.9.1, pandas 2.3.3, numpy 2.5.5) with the port and with the published code. Time per row: the difference of
a large and a small source (about 3 s and a quarter of it per variant), so compile time, imports and model registration
are not in it. Text and JSON inputs go through FROM_BASE64 in both executions. The audio inputs lose their error row
(wrong sample rate): a UDF exception fails the query.

IN_PROCESS port against INLINE port, geometric mean over the 11 cases (min to max):
- pre: 1.7 times slower (0.3 to 6.0). INLINE is faster for tabular (3 to 4 times), text (2 to 6) and audio_ast (2); slower
  for the image resizing of vision (0.3, numpy fancy indexing, E129) and audio_wav2vec2 (0.7).
- post: 3.7 times slower (1.2 to 14.6). INLINE is faster in every case.
- pre + model + post: 1.05 (0.35 to 2.95). The model dominates: MODEL_INFERENCE takes 60 ms (MiniLM) to 4.7 s (AST) per
  row on the one worker thread, as onnxruntime with one thread (DistilBERT 228 ms, ViT 639 ms, AST 4.8 s).
  Exceptions: tabular, where the model is small (titanic 0.018 ms per row INLINE against 0.055 IN_PROCESS port), and
  vision_mobilenet (73 ms INLINE against 26 ms IN_PROCESS port), where the resizing is larger than the model.

IN_PROCESS with the published code (the libraries) against INLINE port:
- tabular: the sklearn/pandas pre takes 6.6 to 6.8 ms per row, INLINE 0.003 to 0.007 ms (1000 to 2500 times); end to end
  7 ms against 0.02 to 0.1 ms.
- vision pre: PIL's C resizing takes 3 to 8 ms per row, INLINE 34 to 95 ms (10 to 24 times slower in Codon). End to end it
  shows only for mobilenet (11 ms against 73 ms); for ViT and YOLOS the model dominates.
- text: pre 2.5 to 5 times faster INLINE, post 1.5 to 24 times; end to end within 6 %.
- The 5 published post UDFs in Codon: within 0.9 to 1.7 times the INLINE port.

Fixed on the way (NES): systest replaced NES_UDF_PATH, now it keeps the caller's directories after pyudfs; the CPython
bridge put the whole NES_UDF_PATH on sys.path as one entry, now it splits it at ':' as Codon and the UDF processes do.

## E133, 2026-11-25: the published post code in Codon, time per row (NES 49d18278fd, Codon fork 508544f)

`bench.py --stages post --verbatim-codon`, `results/E133-ml-bench-verbatim.jsonl`, chart
`results/E133-ml-bench-verbatim.png`. The 5 verbatim post UDFs that Codon compiles (torch and scipy shims, labels as
globals), per row:

| UDF | Codon, published code | Codon, port | CPython, published code | CPython, port |
|---|---|---|---|---|
| text_sst2 | 1.4 us | 1.1 us | 22.4 us | 12.6 us |
| text_twitter_roberta | 3.3 us | 3.3 us | 33.3 us | 21.0 us |
| text_minilm | 305 us | 228 us | 630 us | 430 us |
| audio_ast | 43.7 us | 41.3 us | 30.7 us | 45.6 us |
| vision_vit | 92.2 us | 92.0 us | 47.9 us | 68.1 us |

- The shims cost little: the published code in Codon is within 1.0 to 1.3 times the Codon port.
- Against PyTorch (CPython, published code): Codon is 16, 10 and 2 times faster for sst2, twitter_roberta and minilm,
  and 1.4 and 1.9 times slower for audio_ast and vision_vit.
- Cause of the vit/ast gap: topk. In the vit post (`repros/perf_topk_softmax.py` and a split of the UDF into steps),
  frombuffer takes 0.1 us, softmax 7 us, topk(5) of 1000 values 43 us: the shim (and the port) sorts all values
  (argsort, 30 us for 1000 values) where PyTorch selects k. np.argpartition takes 2.8 us in Codon. Module globals are
  not the cause: a read of a 10000-entry module dict costs 0.04 us per call (`repros/perf_module_globals.py`).

## E132, 2026-11-25: labels as globals instead of AutoConfig (NES fcddc820d1, Codon fork 508544f)

`results/E132-ml-codon.jsonl`: the same statuses as E131 (verbatim 5 of 22, port 22 of 22). A UDF that loads labels, a
vocabulary or weights from files is no test case; in a query that data is a global. The four post UDFs that used
`AutoConfig.from_pretrained` (text_sst2, vision_vit, audio_ast, text_twitter_roberta) now build `config` from a global
label list (`# Wrapper` lines; ImageNet and AudioSet from the generated label modules), the rest of the published code
unchanged. The AutoConfig shim, `make_hf_configs.py` and its run.sh step of E131 are removed. Kept: the torch and
scipy.special shims and bytearray. For the same reason there is no tokenizer shim: the text pre UDFs read their
vocabulary from files (`from_pretrained`, and even `BertTokenizer(vocab_file=...)`); the port level covers them.

## E131, 2026-11-25: transformers.AutoConfig and scipy.special shims (AutoConfig replaced by E132) (NES d30c5d6ec2, Codon fork 508544f)

`results/E131-ml-codon.jsonl`. Verbatim: 5 ok of 22 (E130: 1). New ok, the published post code unchanged: text_sst2,
vision_vit, audio_ast (torch + AutoConfig) and text_twitter_roberta (numpy + scipy.special.softmax + AutoConfig). With
text_minilm, 5 of the 11 verbatim post UDFs run. Port: 22 of 22.

- NES, compat plugin: `transformers` with `AutoConfig.from_pretrained` (id2label, label2id, num_labels, model_type) and
  `scipy.special.softmax`. A UDF cannot read files, so AutoConfig takes the configuration from the module
  `nes_hf_configs` on the import path; `codon-plugins/compat/tools/make_hf_configs.py OUT.py MODEL...` writes it from
  the local Hugging Face cache (a config without id2label gets transformers' default LABEL_0, LABEL_1). run.sh writes it
  for the ML suite into generated/, and the verbatim cases have generated/ on their import path (a harness setting).
- Left at the verbatim level: tokenizers and processors of transformers (AutoTokenizer, DistilBertTokenizer,
  Wav2Vec2Processor, AutoFeatureExtractor, YolosImageProcessor, the NER pipeline: 9 UDFs), PIL (2), timm (2), joblib
  with sklearn/pandas (4).

Regression E131 against E130: no status change outside the ML suite.

## E130, 2026-11-25: PyTorch shim and bytearray (NES d988caa1eb, Codon fork 508544f)

`results/E130-ml-codon.jsonl`. Verbatim: 1 ok of 22 (E128: 0). New ok: text_minilm verbatim_post, the model card's
sentence-transformers mean pooling and `F.normalize`, unchanged. Port: 22 of 22 as before.

- NES, compat plugin: module `torch` (with `torch.nn.functional`), a Tensor over a numpy array with the operations that
  the model cards apply to a model output: frombuffer, reshape/view, indexing, item, tolist, argmax, softmax,
  log_softmax, sigmoid, topk (a pair with `.values` and `.indices`), sort, sum, mean, clamp, norm, unsqueeze, expand,
  arithmetic with PyTorch's float32 rule, `F.normalize`, `no_grad`. MODEL_INFERENCE runs the model. Not supported:
  autograd, devices, in-place operations, the rest of the API (a missing name does not compile). The order of equal
  values in topk is the lower index first; PyTorch does not specify it.
- NES, compat plugin: `bytearray` (it was an empty class): constructors from bytes, a size, a list of ints and a str,
  indexing, slicing, item assignment, append, extend, `+=`, decode, hex, `bytes(bytearray)`; np.frombuffer reads it.
- The other 10 verbatim post UDFs now pass `import torch` and stop at the next library: transformers (6, mostly
  `AutoConfig` for `id2label`), joblib (2), scipy.special (1), timm.data (1).

New repros: `ml/repros/min_torch_shim.py` (against PyTorch: `--reference-python "$ML_PYTHON"`), `fuzz/repros/
min_bytearray.py`, both ok. Regression E130 against E128: no status change except the new repro. UDF systests: 387
pass in INTERPRETER and COMPILER modes (the titanic pipeline included), 6 environment failures.

## E129, 2026-11-25: time per row (NES 90a3ee5d75 plus the error-row fix of bench.py, Codon fork 508544f)

`bench.py BUILD results/E129-ml-bench.jsonl`, chart `results/E129-ml-bench.png` (`plot_bench.py`). Per case and stage:
the port in nes-python-udf-runner (Codon, PYTHON_COMPAT, median of the timed rounds after a first round), the same port
in CPython 3 of env.sh, and the verbatim level (published code with torch, transformers, PIL, sklearn, ...) in that
CPython. Rows: the case inputs (9 to 17; error rows included, as the runner counts them). Compile and import times are
not in the per-row time.

- Codon against the CPython port: geometric mean 2.3 times faster. Against the published code: 3.6 times faster.
- Faster: all text and tabular UDFs (1.5 to 11 times the CPython port; tabular pre 1100 to 2800 times the sklearn and
  pandas pipeline, which pays the DataFrame per row), audio_ast pre (2 times), the post UDFs except vision.
- Slower: the image resizing of vision pre (Codon 36 to 105 ms per row, CPython port 0.4 to 0.6 of that, PIL's C code
  10 to 20 times faster than Codon), audio_wav2vec2 pre (0.36), vision_mobilenet and vision_vit post (0.7). Without
  PYTHON_COMPAT the times are the same (vision_vit pre 34.9 ms, audio_wav2vec2 pre 1.18 ms).
- Cause of the vision gap: numpy advanced indexing in Codon. `repros/perf_numpy_resample_ops.py` (480x640x3 int64):
  `image[:, index, :]` 13.4 ms in Codon, 1.4 ms in numpy (9 times); the broadcast multiply 0.54 ms against 2.1 ms, the
  contiguous add, shift and clip about equal. lib/pil_resample.py takes one such index per filter tap.
- Codon compile time per UDF: median 11.8 s, maximum 31.4 s (audio_ast pre, numpy FFT and mel filters).

## E128, 2026-11-25: regex, tuple(iterable), dict.get defaults (Codon fork 508544f on nes-none-default, NES claude/cow-module-state)

`results/E128-ml-codon.jsonl`. Port: 22 ok, 0 diff, 0 reject (E127: 21, 0, 1). New ok: text_twitter_roberta port_pre
(GPT-2 byte-level BPE, 13 of 13 rows bit-exact). The verbatim level is unchanged (22 reject, library imports).

Changes:
- NES: module `regex` in the `re` plugin, with the API of `re` (RE2, PCRE2 for lookaround). `\p{L}`, `\p{N}` and
  `\P{...}` work. Not supported: fuzzy matching, V1 set operations, the regex-only keyword arguments. `regex.V1` does
  not exist, so code that asks for it does not compile.
- Codon fork, Python files: `tuple(iterable)` of a list, str, generator or set is a tuple of its items (`DynamicTuple`;
  it was the fields of the class, e.g. a list's array and length). A tuple of T items converts to an expected
  `DynamicTuple[T]` (a pair as the key of a dict whose keys come from `tuple(list)`). `DynamicTuple` has `index(x,
  start, stop)` and `count(x)`, and the repr of a 1-tuple has the trailing comma.
- Codon fork: `dict.get(k, d)` with a default of another type than the values gives `Union[V, D]`. Only when no other
  overload fits (Codon takes the last overload that fits; a first version took `d.get(k, 0)` while V was unknown and
  broke 7 cases of the regression).
- Codon fork: Union comparisons (`<`, `<=`, `>`, `>=`, `==`, `!=`) dispatch on the active types of both sides, with the
  reflected method and identity for `==`/`!=`. Before, `union op x` converted x to the active type of the union and
  raised for a `Union[int, float]` holding an int compared with one holding a float.
- `lib/gpt2_bpe.py`: one `NES:` change, `self.cache: dict[str, str] = {}`. Open in Codon: the type of a field that
  `__init__` sets to an empty container and only a later method fills. Codon types the fields when the object is built,
  so the dict is a dict of NoneType.

New repros: `fuzz/repros/min_tuple_of_list_key.py`, `fuzz/repros/min_dict_get_other_default.py`,
`ml/repros/min_regex_module.py` (needs the regex package: `--reference-python "$ML_PYTHON"`), all ok. Regression E128
against E127: real UDFs ok 170, diff-compat ok 264, repros ok 95 -> 97 (the two new repros), urllib 4, benchmark 28; no
status change in the existing cases.

End-to-end (pre, MODEL_INFERENCE, post in one query): `nes-systests/udf/CodonModelPipelineTitanic.test`, 8 passengers
(3 with missing values), passes in INTERPRETER and COMPILER modes. The model input needs `ASSERT_NOT_NULL(pre(...))`: a UDF
result is always nullable and a model input must not be. The new function ASSERT_NOT_NULL gives its argument as not
nullable and stops the query with error 3016 on a NULL (`nes-systests/function/AssertNotNull.test`). The OpenVINO result
agrees with onnxruntime to 5 digits. The vision models are not in a systest: MobileNet has 10 MB and ViT 346 MB.

## E127, 2026-11-25: round, numpy kernels, BLAS (Codon fork branch nes-none-default, NES claude/cow-module-state)

`results/E127-ml-codon.jsonl`. Port: 21 ok, 0 diff, 1 reject (E125: 18, 1, 3). New ok: vision_mobilenet port_pre (was
diff), text_ner port_post and audio_ast port_pre (were reject). The one reject left is text_twitter_roberta port_pre
(module `regex`). The verbatim level is unchanged (22 reject, library imports).

Changes:
- Codon fork, builtin `round`: Python semantics. round(float) is an int with ties to even; round(float, n) is a float,
  correctly rounded from the exact binary value (runtime function `nes_float_round`: printf/strtod for n >= 0, exact digit
  rounding for n < 0); round(int, n) is an int. Codon's int has 64 bits: a result outside of it raises OverflowError
  (`round(1e22)`), where Python gives a larger int. `float.__round__` is unchanged (time and datetime use it).
- Codon fork, numpy `absolute` with `dtype` on a complex value: the loop complex -> float (it was abs of the real part,
  a silent wrong result, audio_ast gap 13).
- NES: new plugin `numpy` with the 62 `cnp_*` kernels of Codon's runtime (element-wise math of float32/float64,
  complex64 math, sorting with NaN last), implemented with libm and std::sort. The plugin `blas` exports the 22 `cblas_*`
  functions that Codon's numpy calls (it had only `cblas_sdot`). The Codon validation allows the float32 libm functions
  (`hypotf`, `expf`, ...). `nes_float_round` is in the runtime ABI.
- The kernels differ from numpy's own SIMD code in the last bit for some inputs (float32 exp/log/expm1, float64 tanh,
  abs of complex). Codon's Highway kernels also differ from numpy. The ML tolerances accept this.

New repros: `fuzz/repros/min_round_semantics.py` and `ml/repros/min_numpy_kernels.py` (needs numpy: run it with
`--reference-python "$ML_PYTHON"`), both ok. Regression E127 against E126: diff-compat ok 255 -> 264, all changes are
round cases (builtins round_x, round_x_2, round_n_2, str_round_x_2; programs num_c25_round_types, num_c21_float_keys,
c26_json_nested_floats). Repros: min_round_int_returns_float now ok. No status became worse. UDF systests: 386 pass in
INTERPRETER and COMPILER modes, 5 environment failures as before.

Found while writing the kernel repro (not fixed): `a.dtype == np.float32` is rejected (`==` on two types); no `format()`
builtin; no nested format spec in f-strings (`f"{v:.{n}g}"`).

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
