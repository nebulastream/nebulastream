# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_qa case: model, ONNX export, vocabulary module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 768] (input_ids and attention_mask, padded to
  384) and one float32 output [1, 2, 384] (start and end logits). The wrapper casts the input to int64.
- The post UDFs take three arguments, the question, the context and the logits: inputs/post.jsonl rows are
  [question, context, {"b64": logits}], with the logits of the exported model (onnxruntime) on the verbatim
  pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the model card's pipeline("question-answering") result (transformers 4.57.6, see
  pipeline_reference.py: transformers 5 has no such pipeline), pre + ONNX + verbatim post, and the argmax decoding of the
  model card's TensorFlow example (start_logits.argmax, end_logits.argmax, tokenizer.decode) on the ONNX logits.
- Prints where the port differs from the verbatim level (in CPython).
"""

import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from transformers import AutoModelForQuestionAnswering, AutoTokenizer  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "distilbert/distilbert-base-cased-distilled-squad"
MAX_SEQ_LEN = 384
# The CPython of env.sh with transformers 4.57.6 (the last version with the question-answering pipeline).
PIPELINE_PYTHON = ["uv", "run", "--python", "3.12", "--index", "https://download.pytorch.org/whl/cpu",
                   "--index-strategy", "unsafe-best-match", "--with", "torch==2.15.0", "--with", "transformers==4.57.6",
                   "python", "-I"]


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_SEQ_LEN].to(torch.int64)
        mask = x[:, MAX_SEQ_LEN:].to(torch.int64)
        output = self.model(input_ids=ids, attention_mask=mask)
        return torch.stack((output.start_logits, output.end_logits), dim=1)


def same_answer(a, b, rtol=1e-5, atol=1e-6):
    return (set(a) == set(b) and abs(a["score"] - b["score"]) <= atol + rtol * abs(b["score"])
            and all(a[key] == b[key] for key in a if key != "score"))


def pipeline_results():
    script = os.path.join(CASE, "pipeline_reference.py")
    output = subprocess.run(PIPELINE_PYTHON + [script, os.path.join(CASE, "inputs/pre.jsonl")], check=True,
                            capture_output=True, text=True).stdout
    return [json.loads(line) for line in output.splitlines() if line.startswith("{")]


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
    assert not tokenizer.do_lower_case and tokenizer.padding_side == "right"
    vocab = sorted(tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    mlprep.write_vocab_module("vocab_distilbert_base_cased_squad", [token for token, _ in vocab])

    model = AutoModelForQuestionAnswering.from_pretrained(MODEL, attn_implementation="eager").eval()
    onnx_path = os.path.join(mlprep.model_dir("text_qa"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    # A real input: tracing records the control flow of this example (an all-zero mask takes other paths).
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre("a b", "c d"), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(AutoModelForQuestionAnswering.from_pretrained(MODEL, attn_implementation="eager").eval())

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    piped_all = pipeline_results()
    assert len(piped_all) == len(rows), piped_all

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff = [], [], 0, 0, 0.0
    for (question, context), piped in zip(rows, piped_all):
        tensor = verbatim_pre.pre(question, context)
        logits = mlprep.run_onnx(session, tensor, (1, 2 * MAX_SEQ_LEN))
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        onnx_logits = np.frombuffer(logits, dtype=np.float32)
        max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_logits - reference.numpy().ravel()).max()))
        assert np.allclose(onnx_logits, reference.numpy().ravel(), atol=1e-4), question
        post_rows.append([question, context, mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(question, context, logits))
        agrees = same_answer(result, piped, rtol=1e-4, atol=1e-5)
        # The model card's TensorFlow example: argmax of the start and end logits, decode the tokens between them.
        ids = np.frombuffer(tensor, dtype=np.float32)[:MAX_SEQ_LEN].astype(np.int64)
        start_logits, end_logits = onnx_logits.reshape(2, MAX_SEQ_LEN)
        answer_start_index, answer_end_index = int(start_logits.argmax()), int(end_logits.argmax())
        argmax_answer = tokenizer.decode(ids[answer_start_index:answer_end_index + 1])
        expected.append({"input": [question, context], "pipeline": piped, "pre_onnx_post": result, "agrees": agrees,
                         "argmax_decode": argmax_answer, "argmax_decode_agrees": argmax_answer == piped["answer"]})
        if not agrees:
            print("pipeline differs:", repr(question), piped, result)
        if argmax_answer != piped["answer"]:
            print("argmax decode differs:", repr(question), repr(argmax_answer), repr(piped["answer"]))
        if port_pre.pre(question, context) != tensor:
            pre_mismatches += 1
            print("port pre differs:", repr(question))
        ported = json.loads(port_post.post(question, context, logits))
        if not same_answer(ported, result):
            post_mismatches += 1
            print("port post differs:", repr(question), ported, result)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"argmax decode agrees on {sum(e['argmax_decode_agrees'] for e in expected)}, "
          f"port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
