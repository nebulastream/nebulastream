# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the chain_whisper case: openai/whisper-tiny with greedy decoding, the loop inside ONE ONNX model.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- $ML_MODELS/chain_whisper/model.onnx: encoder + greedy decoding loop (ONNX Loop, see whisper_loop.py): input the
  log-mel features [1, 80, 3000], output the token ids [1, 64] as float32, padded with <|endoftext|>.
- generated/vocab_whisper.py: ids 0..50256 of the vocabulary (the port post).
- inputs/pre.jsonl: the clips of cases/audio_wav2vec2 (rows [sample_rate, base64 float32 samples]).
- inputs/post.jsonl: the output of model.onnx (onnxruntime) on the verbatim pre of each valid clip.
- expected/e2e.jsonl: per clip the transformers automatic-speech-recognition pipeline, variant (a) pre + ONNX + verbatim
  post, variant (b) verbatim_udf.transcribe(), and the port chain (port pre + ONNX + port post).
- $ML_MODELS/chain_whisper/data/chain_whisper/clips.csv: the rows of query.test (the 16 kHz clips).
Checks: the torch loop against generate(), the ONNX loop against the torch loop (token ids), the port pre against the
verbatim pre (max abs diff, and the tokens of the ONNX loop on both), the port post against the verbatim post (the clips
and random id sequences). Prints onnxruntime and CPython times per clip (one thread).
"""

import base64
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
NAME = "chain_whisper"
MODEL = "openai/whisper-tiny"
MAX_NEW_TOKENS = 64
SHAPE = (1, 80, 3000)


def ids_of(tokens_bytes):
    return [int(i) for i in np.frombuffer(tokens_bytes, dtype=np.float32)]


def main():
    import onnxruntime
    import torch
    from transformers import WhisperForConditionalGeneration, WhisperProcessor, pipeline

    sys.path.insert(0, CASE)
    import whisper_loop

    torch.set_num_threads(1)
    rows = mlprep.read_rows(os.path.join(CASE, "../audio_wav2vec2/inputs/pre.jsonl"))
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), rows)

    processor = WhisperProcessor.from_pretrained(MODEL)
    vocab = sorted(processor.tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [index for _, index in vocab] == list(range(len(vocab)))
    eot = processor.tokenizer.convert_tokens_to_ids("<|endoftext|>")
    mlprep.write_vocab_module("vocab_whisper", [token for token, _ in vocab[:eot]])

    model = WhisperForConditionalGeneration.from_pretrained(MODEL, attn_implementation="eager").eval()
    encoder_cross = whisper_loop.EncoderCross(model).eval()
    step = whisper_loop.Step(model, MAX_NEW_TOKENS).eval()
    stages = {name: mlprep.load_case_module(CASE, name)
              for name in ("verbatim_pre", "verbatim_post", "port_pre", "port_post", "verbatim_udf")}

    directory = mlprep.model_dir(NAME)
    onnx_path = os.path.join(directory, "model.onnx")
    encoder_path, step_path = os.path.join(directory, "encoder.onnx"), os.path.join(directory, "step.onnx")
    example = torch.from_numpy(np.frombuffer(stages["verbatim_pre"].pre(*rows[0]), np.float32).copy()).reshape(SHAPE)
    with torch.no_grad():
        whisper_loop.export(encoder_cross, step, example, encoder_path, step_path)
    whisper_loop.compose(encoder_path, step_path, step, onnx_path)
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(onnx_path, options, providers=["CPUExecutionProvider"])
    transcribe = pipeline("automatic-speech-recognition", model=MODEL)

    post_rows, expected, query, pre_diff, token_mismatch_port_pre, post_mismatches = [], [], [], 0.0, 0, 0
    times = {"ort": [], "torch_loop": [], "generate": [], "verbatim_udf": [], "port_pre": [], "port_post": []}
    for rate, data in rows:
        audio = np.frombuffer(base64.b64decode(data), dtype="<f4")
        try:
            tensor = stages["verbatim_pre"].pre(rate, data)
        except ValueError as error:
            print(f"rate {rate}: verbatim pre raises ValueError ({str(error)[:60]}...)")
            continue
        features = torch.from_numpy(np.frombuffer(tensor, np.float32).copy()).reshape(SHAPE)
        with torch.no_grad():
            start = time.perf_counter()
            reference = model.generate(features, language="en", task="transcribe", max_new_tokens=MAX_NEW_TOKENS)[0].tolist()
            times["generate"].append(time.perf_counter() - start)
            start = time.perf_counter()
            loop = [int(i) for i in whisper_loop.generate(encoder_cross, step, features)[0].tolist()]
            times["torch_loop"].append(time.perf_counter() - start)
        start = time.perf_counter()
        tokens = mlprep.run_onnx(session, tensor, SHAPE)
        times["ort"].append(time.perf_counter() - start)
        onnx_ids = ids_of(tokens)
        generated = [i for i in loop if i != whisper_loop.EOS]
        assert generated == reference, (generated, reference)
        assert onnx_ids == loop, (onnx_ids, loop)
        post_rows.append([mlprep.b64(tokens)])
        result = stages["verbatim_post"].post(tokens)

        start = time.perf_counter()
        port_tensor = stages["port_pre"].pre(rate, data)
        times["port_pre"].append(time.perf_counter() - start)
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_tensor, np.float32)
                                              - np.frombuffer(tensor, np.float32)).max()))
        port_tokens = mlprep.run_onnx(session, port_tensor, SHAPE)
        if ids_of(port_tokens) != onnx_ids:
            token_mismatch_port_pre += 1
            print("tokens differ with the port pre:", ids_of(port_tokens), onnx_ids)
        start = time.perf_counter()
        port_result = stages["port_post"].post(port_tokens)
        times["port_post"].append(time.perf_counter() - start)
        if stages["port_post"].post(tokens) != result:
            post_mismatches += 1
            print("port post differs:", repr(stages["port_post"].post(tokens)), repr(result))

        start = time.perf_counter()
        udf = stages["verbatim_udf"].transcribe(rate, data)
        times["verbatim_udf"].append(time.perf_counter() - start)
        piped = transcribe({"raw": audio.copy(), "sampling_rate": rate})["text"]
        expected.append({"input": f"{rate} Hz, {len(audio)} samples", "pipeline": piped, "pre_onnx_post": result,
                         "verbatim_udf": udf, "port_chain": port_result,
                         "agrees": result == piped == udf == port_result})
        query.append((rate, data, port_result, udf))

    # random id sequences: ordinary tokens, special and timestamp tokens, and byte tokens that are no valid UTF-8 alone
    rng = np.random.default_rng(0)
    for _ in range(300):
        ids = list(rng.integers(0, len(vocab), size=int(rng.integers(1, MAX_NEW_TOKENS + 1))))
        ids += list(rng.integers(0, 256, size=3))
        tokens = np.array(ids, dtype=np.float32).tobytes()
        if stages["port_post"].post(tokens) != stages["verbatim_post"].post(tokens):
            post_mismatches += 1
            print("port post differs (random ids):", repr(stages["port_post"].post(tokens)),
                  repr(stages["verbatim_post"].post(tokens)))

    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    data_dir = os.path.join(directory, "data", NAME)
    os.makedirs(data_dir, exist_ok=True)
    with open(os.path.join(data_dir, "clips.csv"), "w", encoding="ascii") as file:
        for rate, data, _, _ in query:
            file.write(f"{rate},{data}\n")
    for entry in expected:
        print(entry)
    print(f"query.test data: {data_dir}/clips.csv ({len(query)} rows); expected transcripts (port chain | udf):")
    for _, _, port_result, udf in query:
        print(f"  {port_result!r} | {udf!r}")
    print(f"{len(expected)} inputs, model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB, all four agree on "
          f"{sum(e['agrees'] for e in expected)}, pipeline agrees with (a) on "
          f"{sum(e['pipeline'] == e['pre_onnx_post'] for e in expected)}; ONNX loop == torch loop == generate(); "
          f"port vs verbatim: pre max abs diff {pre_diff:.3e}, ONNX tokens differ on the port pre for "
          f"{token_mismatch_port_pre}, post differs on {post_mismatches} (of {len(expected)} clips + 300 random)")
    for key, values in times.items():
        print(f"  {key}: mean {1000 * np.mean(values):.1f} ms per clip (min {1000 * np.min(values):.1f}), one thread")


if __name__ == "__main__":
    main()
