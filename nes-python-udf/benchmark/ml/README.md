# ML pre- and post-processing suite

The suite measures how easily the Python code around a small machine-learning model runs as NES UDFs. For most models
on Hugging Face, the model is not the problem: NES runs it with `MODEL_INFERENCE` (OpenVINO, see
`docs/technical/model_inference.md`). The problem is the code before and after the model: tokenizers, image and audio
transforms, label mapping, box decoding, feature encoding.

A deployed model is one query:

```sql
SELECT post(MODEL_INFERENCE(model, SELECT pre(input) ...)) ...
```

- `pre`: a Python UDF from the raw input (text, image pixels, audio samples, table row) to the model input tensor.
- `MODEL_INFERENCE`: one float32 tensor in, one float32 tensor out, one call per tuple. A VARSIZED field carries the whole
  tensor as little-endian float32 bytes.
- `post`: a Python UDF (argument declared `VARSIZED BYTES`) from the output tensor to the result (a label, a score, JSON).

## Levels

Each case has the pre and post UDFs at two levels:

- `verbatim_*.py`: the code as the model card or the official library gives it (transformers, torch, PIL, sklearn, ...).
  Lines marked `# Wrapper` are the glue that NES needs (the single float32 tensor, bytes in and out). They are not part of
  the published code. This level shows what a user can deploy without changes.
- `port_*.py`: the same steps without the heavy libraries: plain Python and numpy, and library code that a user can copy
  (for example transformers' slow tokenizers, in `lib/`, copied verbatim with their license). This level shows what is
  possible with little work. Changes to copied library code are marked `NES:`.

## Layout

```
env.sh                    ML_PYTHON (uv run with torch-cpu, transformers, ...; nothing installed), ML_MODELS, HF_HOME
run.sh BUILD EXPERIMENT   codon_diff on all cases -> ../results/EXPERIMENT-ml-codon.jsonl
lib/                      library code copied for the port level (verbatim, with license header)
generated/                modules made by prepare.py (vocabularies, label lists); not committed
tools/mlprep.py           helpers of the prepare.py scripts
cases/<area>_<name>/
  prepare.py              downloads the model, exports model.onnx to $ML_MODELS/<case>/, writes inputs/post.jsonl and
                          expected/e2e.jsonl, checks the port against the verbatim level in CPython
  verbatim_pre.py, verbatim_post.py, port_pre.py, port_post.py   (codon_diff cases)
  inputs/pre.jsonl        raw inputs (JSON rows); inputs/post.jsonl: model outputs ({"b64": float32 bytes})
  expected/e2e.jsonl      per input: the official pipeline result, and pre + ONNX + verbatim post
```

## Case files

Each UDF file is a `codon_diff` case (see `../fuzz/codon_diff.py`):

```
# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=... atol=...        (pre: the tensor; post: `json` with float tolerance)
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=<hub id> level=verbatim|port stage=pre|post
# Source: <URL of the code that the file follows>
```

- A post UDF takes `args=BYTES`; its inputs are `{"b64": ...}` rows.
- Inputs that are not text (images, audio, table rows) are JSON values that the pre UDF decodes. Images are raw RGB pixels
  as base64 text with width and height (`[w, h, "<base64>"]`), so the UDF does not decode JPEG or PNG. A case may add a
  decoding variant.
- Results are compared with the CPython of `env.sh`. For the verbatim level only this CPython has the libraries.

## Running

```bash
source env.sh
(cd cases/text_sst2 && $ML_PYTHON prepare.py)
./run.sh ../../../cmake-build-relwithdebinfo-libstdcxx-none E121
```

Results and analysis go to `FINDINGS.md`.
