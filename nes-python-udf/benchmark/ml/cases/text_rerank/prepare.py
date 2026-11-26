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
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 1536] (input_ids, attention_mask and
  token_type_ids of the pair, padded to 512) and one float32 output [1, 1] (the logit). The wrapper casts the input to int64.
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


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_LENGTH].to(torch.int64)
        mask = x[:, MAX_LENGTH:2 * MAX_LENGTH].to(torch.int64)
        token_types = x[:, 2 * MAX_LENGTH:].to(torch.int64)
        return self.model(input_ids=ids, attention_mask=mask, token_type_ids=token_types).logits


def single_thread_seconds(path, tensor, shape, runs=20):
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    mlprep.run_onnx(session, tensor, shape)
    start = time.perf_counter()
    for _ in range(runs):
        mlprep.run_onnx(session, tensor, shape)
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
    # A real input: tracing records the control flow of this example (an all-zero mask takes other paths).
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre("a b", "c d"), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval())
    cross_encoder = CrossEncoder(MODEL)
    assert isinstance(cross_encoder.activation_fn, torch.nn.Identity), cross_encoder.activation_fn

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    predicted = cross_encoder.predict([tuple(row) for row in rows])

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff = [], [], 0, 0, 0.0
    for (query, passage), score in zip(rows, predicted):
        tensor = verbatim_pre.pre(query, passage)
        logits = mlprep.run_onnx(session, tensor, (1, 3 * MAX_LENGTH))
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        onnx_logits = np.frombuffer(logits, dtype=np.float32)
        max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_logits - reference.numpy().ravel()).max()))
        assert np.allclose(onnx_logits, reference.numpy().ravel(), atol=1e-4), query
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        agrees = abs(result - float(score)) <= 1e-4 + 1e-4 * abs(float(score))
        tokens = int(np.frombuffer(tensor, dtype=np.float32)[MAX_LENGTH:2 * MAX_LENGTH].sum())
        expected.append({"input": [query, passage], "pipeline": float(score), "pre_onnx_post": result, "agrees": agrees,
                         "tokens": tokens})
        if not agrees:
            print("CrossEncoder.predict differs:", repr(query[:40]), float(score), result)
        if port_pre.pre(query, passage) != tensor:
            pre_mismatches += 1
            print("port pre differs:", repr(query[:40]), repr(passage[:40]))
        if abs(json.loads(port_post.post(logits)) - result) > 1e-6:
            post_mismatches += 1
            print("port post differs:", repr(query[:40]))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}")
    print(f"ONNX size {os.path.getsize(onnx_path) / 1e6:.1f} MB, onnxruntime 1 thread "
          f"{single_thread_seconds(onnx_path, tensor, (1, 3 * MAX_LENGTH)) * 1000:.1f} ms per call")
    print(f"{len(expected)} inputs (tokens {[e['tokens'] for e in expected]}), CrossEncoder.predict agrees on "
          f"{sum(e['agrees'] for e in expected)}, port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
