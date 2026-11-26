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
- Exports the model as a stock export (as optimum or the transformers ONNX guide export it, no wrapper for NES): the inputs
  input_ids and attention_mask (int64 [batch, sequence], both dynamic) and the outputs start_logits and end_logits (float32
  [batch, sequence]). NES runs it with one VARSIZED field per tensor; the token ids are not padded (first window of 384).
- The post UDFs take four arguments, the question, the context and the two outputs: inputs/post.jsonl rows are
  [question, context, {"b64": start_logits}, {"b64": end_logits}], with the outputs of the exported model (onnxruntime) on
  the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the model card's pipeline("question-answering") result (transformers 4.57.6, see
  pipeline_reference.py: transformers 5 has no such pipeline), pre + ONNX + verbatim post, and the argmax decoding of the
  model card's TensorFlow example (start_logits.argmax, end_logits.argmax, tokenizer.decode) on the ONNX logits.
- Prints where the port differs from the verbatim level (in CPython).
"""

import json
import os
import subprocess
import sys
import time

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


INPUTS = ["input_ids", "attention_mask"]
OUTPUTS = ["start_logits", "end_logits"]


def feed(pre_module, question, context):
    ids = pre_module.pre(question, context)
    return {"input_ids": np.frombuffer(ids, dtype=np.int64).reshape(1, -1),
            "attention_mask": np.frombuffer(pre_module.mask(ids), dtype=np.int64).reshape(1, -1)}


def single_thread_ms(path, inputs, runs=10):
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    session.run(None, inputs)
    start = time.perf_counter()
    for _ in range(runs):
        session.run(None, inputs)
    return (time.perf_counter() - start) / runs * 1e3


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
    # A real input: tracing records the control flow of this example.
    example = tuple(torch.from_numpy(value.copy()) for value in feed(verbatim_pre, "a b", "c d").values())
    sequence = {0: "batch", 1: "sequence"}
    torch.onnx.export(model, example, onnx_path, input_names=INPUTS, output_names=OUTPUTS,
                      dynamic_axes={name: sequence for name in INPUTS + OUTPUTS}, opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    assert [i.name for i in session.get_inputs()] == INPUTS and [o.name for o in session.get_outputs()] == OUTPUTS
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = AutoModelForQuestionAnswering.from_pretrained(MODEL, attn_implementation="eager").eval()

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    piped_all = pipeline_results()
    assert len(piped_all) == len(rows), piped_all

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff, lengths = [], [], 0, 0, 0.0, []
    for (question, context), piped in zip(rows, piped_all):
        inputs = feed(verbatim_pre, question, context)
        lengths.append(inputs["input_ids"].shape[1])
        start_logits, end_logits = session.run(None, inputs)
        with torch.no_grad():
            reference = reference_model(**{k: torch.from_numpy(v.copy()) for k, v in inputs.items()})
        for onnx_value, torch_value in ((start_logits, reference.start_logits), (end_logits, reference.end_logits)):
            max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_value - torch_value.numpy()).max()))
            assert np.allclose(onnx_value, torch_value.numpy(), atol=1e-4), question
        outputs = [np.ascontiguousarray(value, dtype=np.float32).tobytes() for value in (start_logits, end_logits)]
        post_rows.append([question, context] + [mlprep.b64(value) for value in outputs])
        result = json.loads(verbatim_post.post(question, context, *outputs))
        agrees = same_answer(result, piped, rtol=1e-4, atol=1e-5)
        # The model card's TensorFlow example: argmax of the start and end logits, decode the tokens between them.
        ids = inputs["input_ids"][0]
        answer_start_index, answer_end_index = int(start_logits.argmax()), int(end_logits.argmax())
        argmax_answer = tokenizer.decode(ids[answer_start_index:answer_end_index + 1])
        expected.append({"input": [question, context], "pipeline": piped, "pre_onnx_post": result, "agrees": agrees,
                         "argmax_decode": argmax_answer, "argmax_decode_agrees": argmax_answer == piped["answer"]})
        if not agrees:
            print("pipeline differs:", repr(question), piped, result)
        if argmax_answer != piped["answer"]:
            print("argmax decode differs:", repr(question), repr(argmax_answer), repr(piped["answer"]))
        port_ids = port_pre.pre(question, context)
        if port_ids != inputs["input_ids"].tobytes() or port_pre.mask(port_ids) != inputs["attention_mask"].tobytes():
            pre_mismatches += 1
            print("port pre differs:", repr(question))
        ported = json.loads(port_post.post(question, context, *outputs))
        if not same_answer(ported, result):
            post_mismatches += 1
            print("port post differs:", repr(question), ported, result)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}; sequence lengths {lengths}")
    print(f"onnxruntime, 1 thread: {single_thread_ms(onnx_path, feed(verbatim_pre, *rows[0])):.1f} ms per call "
          f"({lengths[0]} tokens), model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"argmax decode agrees on {sum(e['argmax_decode_agrees'] for e in expected)}, "
          f"port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
