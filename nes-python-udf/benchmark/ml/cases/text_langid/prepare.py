# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_langid case: model, ONNX export, SentencePiece modules, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 256] (input_ids and attention_mask, padded to
  128) and one float32 output [1, 20] (logits). The wrapper casts the input to int64.
- generated/spm_xlm_roberta_langid.py: the Unigram pieces of tokenizer.json (VOCAB, piece i is line i) and their scores
  (SCORES, line i, repr of the float). generated/charsmap_xlm_roberta_langid.py: the rules of the Precompiled normalizer
  (CHARSMAP, "source\\0normalized\\0..."), read out of the double-array trie of precompiled_charsmap.
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the text-classification pipeline of the model card (top_k=1, truncation=True, tokenizer
  limited to 128 tokens), and whether pre + ONNX + verbatim post gives it.
- Prints where the port differs from the verbatim level (in CPython), on the inputs and on random multilingual text.
"""

import base64
import json
import os
import random
import struct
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
MODEL = "papluca/xlm-roberta-base-language-detection"
MAX_LENGTH = 128


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_LENGTH].to(torch.int64)
        mask = x[:, MAX_LENGTH:].to(torch.int64)
        return self.model(input_ids=ids, attention_mask=mask).logits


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


def decode_charsmap(blob):
    """The rules {source: normalized} of a SentencePiece precompiled_charsmap: a uint32 trie size, a Darts double-array
    trie over the UTF-8 bytes of the sources, and the null-terminated normalized strings (the trie's values are offsets)."""
    (trie_size,) = struct.unpack_from("<I", blob, 0)
    units = struct.unpack_from(f"<{trie_size // 4}I", blob, 4)
    normalized = blob[4 + trie_size:]

    def offset(unit):
        return (unit >> 10) << ((unit & (1 << 9)) >> 6)

    rules = {}
    stack = [(offset(units[0]), b"")]
    while stack:
        position, key = stack.pop()
        for byte in range(1, 256):
            child = position ^ byte
            if child >= len(units) or units[child] & ((1 << 31) | 0xFF) != byte:
                continue
            next_position = child ^ offset(units[child])
            if (units[child] >> 8) & 1:
                start = units[next_position] & ((1 << 31) - 1)
                rules[(key + bytes([byte])).decode("utf-8")] = normalized[start:normalized.index(b"\0", start)].decode("utf-8")
            stack.append((next_position, key + bytes([byte])))
    return rules


def random_texts(count, seed=1):
    """Random strings over scripts of the 20 languages, combining marks, compatibility characters, spaces and controls."""
    ranges = [(0x20, 0x7f), (0xa0, 0x250), (0x300, 0x370), (0x370, 0x500), (0x590, 0x700), (0x900, 0x980), (0xe00, 0xe60),
              (0x3040, 0x3100), (0x4e00, 0x4f00), (0xac00, 0xac40), (0xfb00, 0xfb10), (0xff00, 0xffef), (0x2000, 0x2070),
              (0x2460, 0x2500), (0x1f300, 0x1f700), (0x0, 0x20), (0x1100, 0x1200), (0x600, 0x606), (0x1f3fb, 0x1f400)]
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
    assert {piece: i for i, piece in enumerate(pieces)} == tokenizer.get_vocab()
    assert pieces[:4] == ["<s>", "<pad>", "</s>", "<unk>"]
    assert all("\n" not in piece for piece in pieces)
    write_string_module("spm_xlm_roberta_langid", f"# Generated by prepare.py from {MODEL}'s tokenizer.json: the Unigram "
                        "pieces (piece i is line i of VOCAB) and their scores (line i of SCORES).\n",
                        VOCAB="\n".join(pieces), SCORES="\n".join(repr(score) for _, score in tokenizer_json["model"]["vocab"]))
    rules = decode_charsmap(base64.b64decode(tokenizer_json["normalizer"]["precompiled_charsmap"]))
    assert all("\0" not in source + target for source, target in rules.items())
    write_string_module("charsmap_xlm_roberta_langid", f"# Generated by prepare.py from {MODEL}'s tokenizer.json: the "
                        "rules of the Precompiled normalizer, \"source\\0normalized\\0source\\0normalized...\".\n",
                        CHARSMAP="\0".join(part for rule in sorted(rules.items()) for part in rule))
    print(f"{len(pieces)} pieces, {len(rules)} normalizer rules")

    model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
    onnx_path = os.path.join(mlprep.model_dir("text_langid"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre("a b c"), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    reference_model = SingleTensor(AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval())

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    assert verbatim_post.ID2LABEL == {int(k): v for k, v in model.config.id2label.items()} == port_post.ID2LABEL
    pipe = pipeline("text-classification", model=MODEL, tokenizer=AutoTokenizer.from_pretrained(MODEL, model_max_length=MAX_LENGTH))

    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))
    post_rows, expected, pre_mismatches, post_mismatches, onnx_diff = [], [], 0, 0, 0.0
    for (text,) in rows:
        tensor = verbatim_pre.pre(text)
        logits = mlprep.run_onnx(session, tensor, (1, 2 * MAX_LENGTH))
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        onnx_diff = max(onnx_diff, float(np.abs(np.frombuffer(logits, dtype=np.float32) - reference.numpy().ravel()).max()))
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        (piped,) = pipe(text, top_k=1, truncation=True)
        piped = {"label": piped["label"], "score": float(piped["score"])}
        ((label, score),) = result.items()
        agrees = label == piped["label"] and abs(score - piped["score"]) <= 1e-5 + 1e-4 * piped["score"]
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        if not agrees:
            print("pipeline differs:", repr(text), piped, result)
        if port_pre.pre(text) != tensor:
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        port = json.loads(port_post.post(logits))
        if port.keys() != result.keys() or abs(port[label] - score) > 1e-6 + 1e-5 * score:
            post_mismatches += 1
            print("port post differs:", repr(text), port, result)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch: max abs diff of the logits {onnx_diff:.3g}")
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
    x = np.frombuffer(verbatim_pre.pre(rows[0][0]), dtype=np.float32).reshape(1, 2 * MAX_LENGTH)
    print(f"onnxruntime, 1 thread: {per_call(lambda: single.run(None, {'x': x}), [()] * 5) * 1e3:.0f} ms per call, "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
