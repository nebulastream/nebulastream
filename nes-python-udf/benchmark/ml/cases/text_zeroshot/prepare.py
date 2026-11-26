# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_zeroshot case: model, ONNX export, SentencePiece module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model with the smallest wrapper NES needs: the inputs input_ids and attention_mask (int64 [1, 5, sequence],
  the sequence length dynamic: the 5 pairs (text, hypothesis) of one text, padded to the longest pair) and the output
  logits (float32 [1, 5, 2]: entailment, not_entailment). The wrapper only drops and adds the leading dimension 1, so that
  the pairs are the model's batch: NES feeds one tuple per call, and the leading dimension must be 1. The model is loaded in
  float32 (config.json says float16).
- generated/spm_deberta_v3_zeroshot.py: the Unigram pieces of tokenizer.json (VOCAB, piece i is line i) and their scores
  (SCORES, line i, repr of the float).
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the zero-shot-classification pipeline of the model card (multi_label=False, tokenizer
  limited to 128 tokens), and whether pre + ONNX + verbatim post gives it.
- Prints where the port differs from the verbatim level (in CPython), on the inputs and on random text.
"""

import base64
import json
import os
import random
import sys
import time
import unicodedata

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from huggingface_hub import hf_hub_download  # noqa: E402
from transformers import AutoModelForSequenceClassification, AutoTokenizer, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "MoritzLaurer/deberta-v3-base-zeroshot-v2.0"
MAX_LENGTH = 128
HYPOTHESIS_TEMPLATE = "This text is about {}"


INPUTS = ["input_ids", "attention_mask"]
OUTPUTS = ["logits"]


class PairBatch(torch.nn.Module):
    """input_ids and attention_mask [1, n_labels, sequence], logits [1, n_labels, 2]: NES's MODEL_INFERENCE takes one tuple
    per call, so the leading dimension must be 1, and an input has at most one dynamic dimension besides it (here the
    sequence). Inside, the pairs are the model's batch."""
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, input_ids, attention_mask):
        return self.model(input_ids=input_ids[0], attention_mask=attention_mask[0]).logits.unsqueeze(0)


def feed(pre_module, text, n_labels):
    ids = pre_module.pre(text)
    return {"input_ids": np.frombuffer(ids, dtype=np.int64).reshape(1, n_labels, -1),
            "attention_mask": np.frombuffer(pre_module.mask(ids), dtype=np.int64).reshape(1, n_labels, -1)}


def python_literal(text):
    """A str literal with the characters themselves, except \\, ", and the ASCII controls as \\xHH (Codon takes \\u
    and \\U escapes literally, repros/min_unicode_escapes.py)."""
    escaped = [f"\\x{ord(c):02x}" if ord(c) < 0x20 or c == "\x7f" else "\\" + c if c in "\\\"" else c for c in text]
    return '"' + "".join(escaped) + '"'


def write_string_module(name, header, **strings):
    path = os.path.join(mlprep.ML, "generated", name + ".py")
    with open(path, "w", encoding="utf-8") as file:
        file.write(header)
        for key, value in strings.items():
            file.write(f"{key} = {python_literal(value)}\n")
    return path


def random_texts(count, seed=1):
    """Random strings: ASCII, Latin, combining marks, Hangul jamo, whitespace of all kinds, controls, emoji."""
    ranges = [(0x20, 0x7f), (0x20, 0x7f), (0x20, 0x21), (0x9, 0xe), (0xa0, 0x250), (0x300, 0x370), (0x370, 0x500),
              (0x3000, 0x3001), (0x2000, 0x2070), (0x1100, 0x1200), (0xac00, 0xac40), (0xfb00, 0xfb10), (0x1f300, 0x1f700),
              (0x0, 0x20), (0x1c, 0x20), (0x85, 0x86)]
    generator = random.Random(seed)
    texts = []
    while len(texts) < count:
        text = "".join(chr(generator.randint(*generator.choice(ranges))) for _ in range(generator.randint(1, 24)))
        if all(unicodedata.category(c) not in ("Cn", "Cs") for c in text):
            texts.append(text)
    return texts


def per_call(function, rows, rounds=3):
    """Mean seconds per call of function over the rows, the best of some rounds."""
    best = float("inf")
    for _ in range(rounds):
        start = time.perf_counter()
        for row in rows:
            function(*row)
        best = min(best, (time.perf_counter() - start) / len(rows))
    return best




def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
    with open(hf_hub_download(MODEL, "tokenizer.json"), encoding="utf-8") as file:
        tokenizer_json = json.load(file)
    assert tokenizer_json["model"]["type"] == "Unigram" and tokenizer_json["model"]["unk_id"] == 3
    pieces = [piece for piece, _ in tokenizer_json["model"]["vocab"]]
    assert {piece: i for i, piece in enumerate(pieces)} == {k: v for k, v in tokenizer.get_vocab().items() if k != "[MASK]"}
    assert pieces[:4] == ["[PAD]", "[CLS]", "[SEP]", "[UNK]"]
    assert all("\n" not in piece for piece in pieces)
    write_string_module("spm_deberta_v3_zeroshot", f"# Generated by prepare.py from {MODEL}'s tokenizer.json: the Unigram "
                        "pieces (piece i is line i of VOCAB) and their scores (line i of SCORES).\n",
                        VOCAB="\n".join(pieces), SCORES="\n".join(repr(score) for _, score in tokenizer_json["model"]["vocab"]))
    print(f"{len(pieces)} pieces; normalizer of the transformers tokenizer: {tokenizer.backend_tokenizer.normalizer}")

    model = AutoModelForSequenceClassification.from_pretrained(MODEL, dtype=torch.float32, attn_implementation="eager").eval()
    assert model.config.type_vocab_size == 0
    onnx_path = os.path.join(mlprep.model_dir("text_zeroshot"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    labels = verbatim_pre.classes_verbalized
    assert verbatim_pre.hypothesis_template == HYPOTHESIS_TEMPLATE
    n = len(labels)
    # A real input with padding in some rows: tracing records the control flow of this example.
    example = tuple(torch.from_numpy(value.copy()) for value in feed(verbatim_pre, "a b c", n).values())
    torch.onnx.export(PairBatch(model), example, onnx_path, input_names=INPUTS, output_names=OUTPUTS,
                      dynamic_axes={name: {2: "sequence"} for name in INPUTS}, opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    assert [i.name for i in session.get_inputs()] == INPUTS and [o.name for o in session.get_outputs()] == OUTPUTS
    print("ONNX inputs:", [(i.name, i.type, i.shape) for i in session.get_inputs()],
          "outputs:", [(o.name, o.type, o.shape) for o in session.get_outputs()])
    reference_model = PairBatch(
        AutoModelForSequenceClassification.from_pretrained(MODEL, dtype=torch.float32, attn_implementation="eager").eval())

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    assert verbatim_post.LABEL2ID == model.config.label2id
    assert port_post.ENTAILMENT_ID == verbatim_post.entailment_id()
    assert verbatim_post.classes_verbalized == labels == port_pre.classes_verbalized == port_post.CANDIDATE_LABELS
    assert port_pre.hypothesis_template == HYPOTHESIS_TEMPLATE
    classifier = pipeline("zero-shot-classification", model=MODEL, dtype=torch.float32,
                          tokenizer=AutoTokenizer.from_pretrained(MODEL, model_max_length=MAX_LENGTH))

    def same_result(a, b, rtol, atol):
        return a["labels"] == b["labels"] and all(abs(x - y) <= atol + rtol * abs(y) for x, y in zip(a["scores"], b["scores"]))

    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    post_rows, expected, pre_mismatches, post_mismatches, onnx_diff, lengths = [], [], 0, 0, 0.0, []
    for (text,) in rows:
        inputs = feed(verbatim_pre, text, n)
        lengths.append(inputs["input_ids"].shape[2])
        (onnx_logits,) = session.run(None, inputs)
        logits = np.ascontiguousarray(onnx_logits, dtype=np.float32).tobytes()
        with torch.no_grad():
            reference = reference_model(**{k: torch.from_numpy(v.copy()) for k, v in inputs.items()})
        onnx_diff = max(onnx_diff, float(np.abs(onnx_logits.ravel() - reference.numpy().ravel()).max()))
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        output = classifier(text, labels, hypothesis_template=HYPOTHESIS_TEMPLATE, multi_label=False)
        piped = {"labels": output["labels"], "scores": [float(s) for s in output["scores"]]}
        agrees = same_result(result, piped, rtol=1e-4, atol=1e-5)
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        if not agrees:
            print("pipeline differs:", repr(text), piped, result)
        ported = feed(port_pre, text, n)
        if any(ported[name].tobytes() != inputs[name].tobytes() for name in INPUTS):
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        if not same_result(json.loads(port_post.post(logits)), result, rtol=1e-5, atol=1e-6):
            post_mismatches += 1
            print("port post differs:", repr(text), port_post.post(logits), result)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch: max abs diff of the logits {onnx_diff:.3g}; sequence lengths {lengths}")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")

    texts = random_texts(5000)
    token_mismatches = 0
    for text in texts:
        if port_pre.tokenize(text) != tokenizer(text, add_special_tokens=False)["input_ids"]:
            token_mismatches += 1
            if token_mismatches <= 5:
                print("port tokens differ:", repr(text), port_pre.tokenize(text),
                      tokenizer(text, add_special_tokens=False)["input_ids"])
    print(f"random texts: port tokens differ on {token_mismatches} of {len(texts)}")

    torch.set_num_threads(1)
    logit_rows = [(base64.b64decode(r[0]["b64"]),) for r in post_rows]
    print(f"CPython, us per call: verbatim_pre {per_call(verbatim_pre.pre, rows) * 1e6:.0f}, "
          f"port_pre {per_call(port_pre.pre, rows) * 1e6:.0f}, verbatim_post {per_call(verbatim_post.post, logit_rows) * 1e6:.0f}, "
          f"port_post {per_call(port_post.post, logit_rows) * 1e6:.0f}")
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    single = onnxruntime.InferenceSession(onnx_path, options, providers=["CPUExecutionProvider"])
    x = feed(verbatim_pre, rows[0][0], n)
    print(f"onnxruntime, 1 thread: {per_call(lambda: single.run(None, x), [()] * 3) * 1e3:.0f} ms per call "
          f"(5 x {x['input_ids'].shape[2]} tokens), "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
