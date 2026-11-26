# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_rerank case: model, ONNX export, vocabulary module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as a stock export (as optimum or the transformers ONNX guide export it, no wrapper for NES): the inputs
  input_ids, attention_mask and token_type_ids (int64 [batch, sequence], both dynamic) and the output logits (float32
  [batch, 1]). NES runs it with one VARSIZED field per tensor; the token ids are not padded (truncated to 512).
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, sentence-transformers' CrossEncoder.predict score (model card) and pre + ONNX + verbatim post.
- Prints where the port differs from the verbatim level (in CPython) and the onnxruntime time of one call on one thread.
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import onnxruntime  # noqa: E402
import torch  # noqa: E402
from sentence_transformers import CrossEncoder  # noqa: E402
from transformers import AutoModelForSequenceClassification, AutoTokenizer  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "cross-encoder/ms-marco-MiniLM-L6-v2"
MAX_LENGTH = 512


INPUTS = ["input_ids", "attention_mask", "token_type_ids"]
OUTPUTS = ["logits"]


def feed(pre_module, query, passage):
    ids = pre_module.pre(query, passage)
    return {"input_ids": np.frombuffer(ids, dtype=np.int64).reshape(1, -1),
            "attention_mask": np.frombuffer(pre_module.mask(ids), dtype=np.int64).reshape(1, -1),
            "token_type_ids": np.frombuffer(pre_module.token_types(ids), dtype=np.int64).reshape(1, -1)}


def single_thread_seconds(path, inputs, runs=20):
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    session.run(None, inputs)
    start = time.perf_counter()
    for _ in range(runs):
        session.run(None, inputs)
    return (time.perf_counter() - start) / runs


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
    assert tokenizer.do_lower_case and tokenizer.model_max_length == MAX_LENGTH
    vocab = sorted(tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    # The same vocabulary as bert-base-uncased (text_sst2, text_fillmask write the same module).
    assert tokenizer.get_vocab() == AutoTokenizer.from_pretrained("google-bert/bert-base-uncased").get_vocab()
    mlprep.write_vocab_module("vocab_bert_base_uncased", [token for token, _ in vocab])

    model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
    onnx_path = os.path.join(mlprep.model_dir("text_rerank"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    # A real input: tracing records the control flow of this example.
    example = tuple(torch.from_numpy(value.copy()) for value in feed(verbatim_pre, "a b", "c d").values())
    sequence = {0: "batch", 1: "sequence"}
    torch.onnx.export(model, example, onnx_path, input_names=INPUTS, output_names=OUTPUTS,
                      dynamic_axes={**{name: sequence for name in INPUTS}, "logits": {0: "batch"}}, opset_version=17,
                      dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    assert [i.name for i in session.get_inputs()] == INPUTS and [o.name for o in session.get_outputs()] == OUTPUTS
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
    cross_encoder = CrossEncoder(MODEL)
    assert isinstance(cross_encoder.activation_fn, torch.nn.Identity), cross_encoder.activation_fn

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    predicted = cross_encoder.predict([tuple(row) for row in rows])

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff = [], [], 0, 0, 0.0
    for (query, passage), score in zip(rows, predicted):
        inputs = feed(verbatim_pre, query, passage)
        (onnx_logits,) = session.run(None, inputs)
        onnx_logits = onnx_logits.ravel()
        logits = np.ascontiguousarray(onnx_logits, dtype=np.float32).tobytes()
        with torch.no_grad():
            reference = reference_model(**{k: torch.from_numpy(v.copy()) for k, v in inputs.items()}).logits
        max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_logits - reference.numpy().ravel()).max()))
        assert np.allclose(onnx_logits, reference.numpy().ravel(), atol=1e-4), query
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        agrees = abs(result - float(score)) <= 1e-4 + 1e-4 * abs(float(score))
        tokens = inputs["input_ids"].shape[1]
        expected.append({"input": [query, passage], "pipeline": float(score), "pre_onnx_post": result, "agrees": agrees,
                         "tokens": tokens})
        if not agrees:
            print("CrossEncoder.predict differs:", repr(query[:40]), float(score), result)
        ported = feed(port_pre, query, passage)
        if any(ported[name].tobytes() != inputs[name].tobytes() for name in INPUTS):
            pre_mismatches += 1
            print("port pre differs:", repr(query[:40]), repr(passage[:40]))
        if abs(json.loads(port_post.post(logits)) - result) > 1e-6:
            post_mismatches += 1
            print("port post differs:", repr(query[:40]))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}")
    print(f"ONNX size {os.path.getsize(onnx_path) / 1e6:.1f} MB, onnxruntime 1 thread "
          f"{single_thread_seconds(onnx_path, feed(verbatim_pre, *rows[0])) * 1000:.1f} ms per call ({expected[0]['tokens']} tokens)")
    print(f"{len(expected)} inputs (tokens {[e['tokens'] for e in expected]}), CrossEncoder.predict agrees on "
          f"{sum(e['agrees'] for e in expected)}, port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
