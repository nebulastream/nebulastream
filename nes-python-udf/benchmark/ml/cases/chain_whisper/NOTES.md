# chain_whisper

openai/whisper-tiny (39 M parameters, encoder-decoder), English transcription with greedy decoding: language en, task
transcribe, no timestamps, at most 64 new tokens. The decoder runs once per generated token and each step needs the
token of the step before it. A query cannot express this loop. The case compares two ways to run the loop in NES:

- (a) The loop inside ONE model: `post(MODEL_INFERENCE(whisper_loop, pre(clip)))`. The model has the encoder and the
  greedy decoding loop in one ONNX graph.
- (b) The model inside ONE UDF: `whisper_udf(clip)`, an IN_PROCESS UDF that runs the published code (WhisperProcessor +
  `WhisperForConditionalGeneration.generate`) in CPython with torch. There is no MODEL_INFERENCE.

An INLINE (Codon) version of (b) is not possible. The UDF would have to call the model from Codon code, and NES has no
inference call for Codon UDFs. It was not built.

Result: both variants work in NES and give the same transcripts.

## Stages and files

| File | Stage |
|---|---|
| `verbatim_pre.py` / `port_pre.py` | (a) clip `[rate, base64 float32]` -> log-mel features `[1, 80, 3000]` |
| `whisper_loop.py` | (a) builds `model.onnx` (encoder + loop); used by prepare.py, not a UDF |
| `verbatim_post.py` / `port_post.py` | (a) token ids `[1, 64]` (float32) -> text |
| `verbatim_udf.py` | (b) clip -> text with the model card code (entry `transcribe`) |

- `port_pre.py`: the numpy path of WhisperFeatureExtractor (`_np_extract_fbank_features`) with `lib/hf_audio_utils.py`,
  as in audio_ast. The clip is padded with zeros to 30 s, or cut to 30 s. Then the STFT (n_fft 400, hop 160), the
  80-bin Slaney mel filters, log10, `max(x, x.max() - 8)` and `(x + 4) / 4`. With torch installed, transformers uses
  `torch.stft`. The difference is at most 7.5e-5, so the compare tolerance is 1e-4. On every clip, the ONNX loop gives
  the same token ids for the port features as for the verbatim features.
- `port_post.py`: the Whisper tokenizer is GPT-2's byte-level BPE with added tokens. Decoding needs no merges. The
  vocabulary (ids 0..50256) is `generated/vocab_whisper.py`. With `skip_special_tokens=True`, the ids >= 50257 are
  dropped: `<|endoftext|>`, the language and task tokens, and the timestamp tokens (WhisperTokenizer.decode also drops
  the timestamp tokens with a regex). `lib/gpt2_bpe.Encoder` gives the decoder and byte_decoder tables. Encoder.decode
  does `bytearray(...).decode("utf-8", errors="replace")`, and Codon's compat bytes.decode accepts only
  `errors="strict"`. So the port writes out that last step as `decode_utf8_replace()`. It gives one U+FFFD per maximal
  invalid subpart, as CPython does. A fuzz of 200 000 random byte strings against CPython found no difference.
  `clean_up_tokenization_spaces=True` in the tokenizer config has no effect: transformers 5 ignores it for BPE tokenizers.
- The verbatim post and the verbatim UDF follow the model card ("English to English"). The verbatim UDF uses
  `forced_decoder_ids=processor.get_decoder_prompt_ids(language="english", task="transcribe")`. transformers 5 still
  accepts this argument, with a deprecation warning. `max_new_tokens=64` (marked Wrapper) is the same limit as in (a).
  No test clip reaches this limit.

## The model of (a): encoder + loop in one ONNX graph

`$ML_MODELS/chain_whisper/model.onnx` (232 MB): input `features` [1, 80, 3000] float32. Output `tokens` [1, 64] float32:
the generated ids, padded with 50257 (`<|endoftext|>`) after the end. The prompt `<|startoftranscript|><|en|>
<|transcribe|><|notimestamps|>` is part of the model and is not in the output.

How it is built (`whisper_loop.py`):
1. `EncoderCross`: the HF WhisperEncoder, then the cross-attention K/V projections of the 4 decoder layers ->
   `cross` [4, 2, 6, 1500, 64]. It is traced with the TorchScript exporter (`encoder.onnx`).
2. `Step`: one decoder step. It re-implements the decoder of modeling_whisper.py with the HF weights: pre-LN layers,
   self-attention, cross-attention, GELU MLP, and an output projection tied to the token embedding. The KV cache has a
   fixed size [4, 2, 6, 67, 64]. Step i writes position i with a one-hot blend and masks the positions after i, so all
   shapes are static. The logits processors of `generate()` for this configuration are additive masks:
   `suppress_tokens` at all steps, and `begin_suppress_tokens` at the first generated token. The prompt tokens are
   forced. After EOS the output stays EOS. The step is traced (`step.onnx`).
3. `compose()`: the step graph becomes the body of an ONNX `Loop` node after the encoder graph. The weights of the body
   move to outer-scope initializers. All names in the body get a prefix, because a subgraph must not redefine an outer
   name. The loop carries token, finished, cache and out. The loop condition is `not finished`, so the loop stops after
   EOS (at most 67 iterations). This is greedy decoding with a KV cache. There is no unrolling.

What did not work: `torch.jit.script` of the whole loop with the TorchScript exporter. The exporter's shape inference
for the Loop node serializes the body with its weights inlined as constants, and fails with "The serialized model is
larger than the 2GiB limit". The dynamo exporter (`torch.export` + `while_loop`) needs onnxscript, which is not in
env.sh. I did not try it.

Checks in prepare.py, on all 9 valid clips:
- The torch loop gives the same token ids as `model.generate(language="en", task="transcribe", max_new_tokens=64)`.
- The ONNX loop (onnxruntime) gives the same token ids as the torch loop.
- port pre vs verbatim pre: max abs diff 7.5e-5. The tokens are the same.
- port post vs verbatim post: no difference on the 9 clips and on 300 random id sequences (with special ids, timestamp
  ids and broken UTF-8).

Size: the step graph has a second copy of the 51865 x 384 embedding (Gather for the input, and the transposed matrix
for the logits), so the model is 232 MB and not about 150 MB.

## Transcripts (expected/e2e.jsonl)

| Clip | (a) chain = (b) UDF | transformers pipeline |
|---|---|---|
| 1272-141231-0013 | " The 20s." | same |
| 1272-135031-0009 | " He doesn't work at all." | same |
| 1272-135031-0018 | " Oh no, I'm quite sure he didn't." | same |
| 1272-141231-0024 | " This is physically impossible when conscious." | same |
| 1272-141231-0020 | " just thrust and parry and victory to the stronger." | same |
| 1 s silence | " you" | same |
| 2 s 440 Hz sine | " You" | " Ooh, ooh, ..." (repeats up to the limit) |
| 1 s white noise | " you" | " . . . ..." (repeats up to the limit) |
| 0.1 s clip | " you" | " Thank you." |

On the 3 non-speech clips the pipeline result is different, because `pipeline("automatic-speech-recognition")` gives
no language. It detects the language and has no `max_new_tokens` limit (448 tokens). Its outputs are hallucinations.
On speech and on silence, all four results agree: the pipeline, (a) verbatim, (a) port and (b). The 8 kHz clip makes
the feature extractor raise ValueError, so query.test does not use it.

## Query in NES (query.test)

Both queries pass: `2 queries passed, 0 failed`. `--udf-import-path` for this directory, ML/lib and ML/generated. Data:
`$ML_MODELS/chain_whisper/data/chain_whisper/clips.csv` (9 rows, written by prepare.py). Venv:
/data-ssd/lukas/nes-ml-venv-314.

- (a) `SELECT quoted(post(token_ids)) FROM MODEL_INFERENCE(whisper_loop, (SELECT ASSERT_NOT_NULL(pre(rate, audio)) AS
  features FROM clips))` with pre and post as Codon INLINE (PYTHON_COMPAT). OpenVINO converts the ONNX `Loop` at
  CREATE MODEL and runs it correctly. NES needed no change.
- (b) `SELECT quoted(whisper_udf(rate, audio)) FROM clips`, IN_PROCESS (CPython 3.14 of the venv, torch 2.15,
  transformers 5.24.1).
- `quoted` = `json.dumps`. The transcripts start with a space and contain commas.

## Time per clip (5 s clips, padded to 30 s; this machine has 128 cores)

| | Time per clip |
|---|---|
| (a) onnxruntime, model.onnx, 1 thread | 950 ms (encoder alone: 850 ms; loop: about 100-200 ms) |
| (a) onnxruntime, model.onnx, all threads | 250 ms (encoder alone: 103 ms) |
| (a) NES query (Codon pre + OpenVINO + Codon post), 1 worker thread | 984 ms |
| (a) NES, Codon pre alone | 31 ms (CPython port pre: 69 ms) |
| (a) port post in CPython | 0.1 ms |
| (b) CPython (verbatim_udf.transcribe), torch 1 thread | 1151 ms |
| (b) NES query (IN_PROCESS), torch default threads | 240 ms |
| (b) NES query (IN_PROCESS), OMP_NUM_THREADS=1 | 1140 ms |
| torch: HF generate() / the torch Step loop, 1 thread | 1870 / 1850 ms (eager attention) |

Method for the NES times: systest `-b`, one benchmark round. Each query ran on 9 rows and on 36 rows (the 9 clips 4
times). Time per clip = time difference / 27, so compile time and model load are not in the result. OpenVINO in NES is
compiled with the LATENCY hint, and OMP_NUM_THREADS has no effect on it. Its 984 ms is close to single-thread
onnxruntime. The 30 s encoder is most of the time in all variants: Whisper always encodes a 30 s window.

## codon_diff (Codon, PYTHON_COMPAT=1)

- port_pre.py: ok. Before the fix, `log_spec.max() - 8.0` failed with "unsupported operand type(s) for -: 'float32'
  and 'float'". The port now uses `float(log_spec.max()) - 8.0`. Repro: `repros/min_float32_scalar_arith.py` (reject).
- port_post.py: ok. Before the fix, it failed in the query with "bytes.decode only supports strict UTF-8". Fixed with
  decode_utf8_replace. Repro: `repros/min_bytes_decode_replace.py` (diff: Codon raises, CPython gives a value).
- verbatim_pre.py, verbatim_post.py, verbatim_udf.py: reject ("no module named 'transformers'"). This is the expected
  result.
