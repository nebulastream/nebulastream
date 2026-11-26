# chain_speech_sentiment

A linear chain with one result per row: a speech clip goes to a transcript, and the transcript goes to a sentiment.

```
clip -> pre -> model A: facebook/wav2vec2-base-960h -> glue -> model B: distilbert-base-uncased-finetuned-sst-2-english -> post
              [1, 80000] -> [1, 249, 32] CTC logits    transcript   [1, 256] ids + mask -> [1, 2] logits               {"label", "score", "transcript"}
```

## Stages

| Stage | Verbatim level | Port level | Taken from |
|---|---|---|---|
| pre | `Wav2Vec2Processor` call, padded or cut to 5 s | zero padding, `zero_mean_unit_var_norm` in numpy | copy of cases/audio_wav2vec2 `*_pre.py` |
| glue `transcribe()` | `torch.argmax` + `processor.batch_decode` | CTC greedy decoding in plain Python | cases/audio_wav2vec2 `*_post.py` |
| glue `tokenize()` | `DistilBertTokenizer` call, padded to 128 | lib/bert_wordpiece.py + generated/vocab_bert_base_uncased.py | cases/text_sst2 `*_pre.py` |
| post | `logits.argmax()`, `config.id2label`, softmax score | numpy softmax, `ID2LABEL` literal | cases/text_sst2 `*_post.py`, plus the transcript |

The stage files are copies with changed headers (pre) or merges of two existing files (glue, post), not imports: each
UDF file must be one module that codon_diff and NES load from one directory.

- The glue is the Python between the models: the CTC logits to the transcript (`batch_decode`), then the transcript to
  the tokenizer output (`tokenizer(...)`). The transcript is upper case (the wav2vec2 vocabulary has upper-case letters
  only). The uncased tokenizer has `do_lower_case=True` and makes it lower case, so the glue does not call `.lower()`.
- `glue(data) = tokenize(transcribe(data))` is the codon_diff entry (inputs/glue.jsonl: model A logits). The query calls
  `transcribe()` and `tokenize()` as two UDFs of the same module.
- post takes a second argument, the transcript: `post(sentiment_logits BYTES, transcript VARSIZED)`. The e2e bench must
  pass the transcript (the `transcribe()` result) through to the post UDF.
- Inputs: the 9 rows of cases/audio_wav2vec2/inputs/pre.jsonl with 16 kHz (5 LibriSpeech clips, silence, sine, white
  noise, a 0.1 s clip). The 8 kHz row only tests the `ValueError` of pre and is left out. The 4 non-speech clips give an
  empty transcript; the tokenizer gives `[CLS] [SEP]` for it and model B says POSITIVE 0.748.

## How the chain maps to the query

```sql
SELECT rounded(ASSERT_NOT_NULL(post(sentiment_logits, transcript))) AS result
FROM MODEL_INFERENCE(sst2,
    (SELECT transcript, ASSERT_NOT_NULL(tokenize(transcript)) AS tokens
     FROM (SELECT ASSERT_NOT_NULL(transcribe(ctc_logits)) AS transcript
           FROM MODEL_INFERENCE(wav2vec2, (SELECT ASSERT_NOT_NULL(pre(rate, audio)) AS samples FROM clips)))))
```

MODEL_INFERENCE keeps the fields of its input and appends the model output. So the transcript is a field of the
subquery in front of model B, and the post reads it next to the model B output. Other possible forms and why they are
not used:

- One glue UDF that returns the tensor, plus a second UDF that decodes the model A logits again for the transcript:
  the CTC decoding runs twice, and the query needs the 32 KB model A output in two places.
- The post gets the model A logits again and decodes them: the post then depends on model A, and the stage is no longer
  "after model B" only.

The two-UDF glue has neither problem: each step runs once, and each UDF has one job. The `samples` field (320 KB) and the
`ctc_logits` field (32 KB) are dropped by the projections of the subqueries.

`rounded` is an inline UDF in query.test that rounds the score to 4 digits, so that the result does not depend on the
last bits of OpenVINO against onnxruntime. Expected results: the port chain in CPython with onnxruntime (prepare.py
prints them).

Run (from the repository root, after prepare.py):

```bash
ML=nes-python-udf/benchmark/ml BUILD=cmake-build-relwithdebinfo-libstdcxx-none
NES_UDF_PATH=$PWD/$ML/cases/chain_speech_sentiment:$PWD/$ML/lib:$PWD/$ML/generated \
  $BUILD/nes-systests/systest/systest -t $ML/cases/chain_speech_sentiment/query.test \
  --data /data-ssd/lukas/nes-ml-models/chain_speech_sentiment/data --workingDir /tmp/chain-speech-sentiment \
  -c nes-python-udf/benchmark/harness/single-node.yaml -- --worker.query_engine.number_of_worker_threads=1 \
  --worker.python_udf.venv=/data-ssd/lukas/nes-ml-venv-314
```

The data file (6 rows: the 5 speech clips and the silence clip, about 430 KB per row) is written by prepare.py to
`$ML_MODELS/chain_speech_sentiment/data/chain_speech_sentiment/clips.csv`. systest deletes the `--workingDir`, so do not
put other files in it.

## Models and export

- `model_a.onnx` (378 MB): `Wav2Vec2ForCTC` (eager attention) in a wrapper that returns `.logits`; input `x` float32
  `[1, 80000]`, output `logits` float32 `[1, 249, 32]`. The same export as cases/audio_wav2vec2.
- `model_b.onnx` (268 MB): `DistilBertForSequenceClassification` (eager attention) in a wrapper that splits the input
  into `input_ids` and `attention_mask` and casts them to int64; input `x` float32 `[1, 256]`, output `logits` float32
  `[1, 2]`. The same export as cases/text_sst2.
- onnxruntime against a fresh torch instance: model A max abs diff 2.9e-2 on logits of magnitude up to 36 (argmax equal on
  all frames of all inputs; see cases/audio_wav2vec2/NOTES.md), model B 1.4e-6.
- onnxruntime, 1 thread: model A about 1.7 s per call, model B about 0.2 s per call. These numbers come from a machine
  with load average 136 (other jobs); on an idle machine they are smaller.

## Agreement

- Pipelines (`pipeline("automatic-speech-recognition")` on the clip without padding, then
  `pipeline("sentiment-analysis")` on its text) against pre + ONNX A + verbatim glue + ONNX B + verbatim post: equal
  transcript, equal label, score difference below 1e-4 on 9 of 9 inputs (the scores are equal to the last digit).
- Port against verbatim in CPython, stage by stage: pre max abs diff 0 (bit-equal); transcript equal on 9 of 9; glue
  tensor bit-equal on 9 of 9; post label and transcript equal on 9 of 9, score max abs diff 0.

## codon_diff (Codon, PYTHON_COMPAT=1)

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre | reject | no module named 'transformers' |
| verbatim_glue | reject | no module named 'transformers' |
| verbatim_post | ok | (the torch shim has `frombuffer`, `argmax`, `softmax`, `item`) |
| port_pre | ok | |
| port_glue | ok | |
| port_post | ok | |

No Codon gaps beyond those of cases/audio_wav2vec2 (port_pre has its `np.float32(1e-7)` edit) and cases/text_sst2.

## Query in NES

query.test passes (1 worker thread, single-node topology, OpenVINO): the 6 rows give the expected results of the port
chain in CPython with onnxruntime (score rounded to 4 digits). The 5 Codon functions (pre, transcribe, tokenize, post,
rounded) compile in about 27 s in total; the query runs in 12.5 s with the load average of 136. Nothing had to be bent:
the nesting of two MODEL_INFERENCE operators with UDF subqueries, the pass-through of the transcript field, and the
inline `json.loads`/`json.dumps` of `rounded` work as written.
