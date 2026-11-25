# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[{"b64": "AACAPwAAAMAAAEBAAACAQAAAoMAAAMBAAADgQAAAAAAAABBBAAAgwQAAMEEAAEBB"}], [{"b64": "zcxMPpqZGb8AAIA/MzOzP83MTD0AAADAZmamvzMzM0AAAEBAmpmZPmZmZj/NzMy9"}]]
# codon-fuzz-compare: json rtol=1e-6 atol=1e-7
# The PyTorch shim of the compat plugin against PyTorch (run with --reference-python "$ML_PYTHON"): the tensor operations
# that model cards apply to a model output (12 float32 values as a [1, 12], [3, 4] and [1, 3, 4] tensor). The inputs have
# no equal values: PyTorch does not specify the order of equal values in topk.
import json

import torch
import torch.nn.functional as F


def f(data):
    out = []
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)
    out.append(json.dumps({"shape": list(logits.size())}))
    out.append(json.dumps({"argmax": logits.argmax().item()}))
    out.append(json.dumps({"argmax_dim": logits.argmax(-1).tolist()}))
    probs = torch.softmax(logits, dim=-1)
    out.append(json.dumps({"softmax": probs[0].tolist()}))
    out.append(json.dumps({"softmax_item": probs[0, 3].item()}))
    out.append(json.dumps({"method_softmax": logits.softmax(-1)[0, 0].item()}))
    out.append(json.dumps({"sigmoid": logits[0].sigmoid().tolist()}))
    scores, ids = logits.softmax(-1)[0].topk(5)
    out.append(json.dumps({"topk_scores": scores.tolist()}))
    out.append(json.dumps({"topk_ids": ids.tolist()}))
    values, indices = torch.topk(logits.softmax(dim=1) * 100, k=3)
    out.append(json.dumps({"topk_fn_values": values[0].tolist()}))
    out.append(json.dumps({"topk_fn_indices": indices[0].tolist()}))
    out.append(json.dumps({"topk_values_field": logits[0].topk(2).values.tolist()}))
    grid = logits.reshape(3, 4)
    out.append(json.dumps({"sum_dim": torch.sum(grid, 1).tolist()}))
    out.append(json.dumps({"method_sum": grid.sum(0).tolist()}))
    out.append(json.dumps({"sum_all": grid.sum().item()}))
    out.append(json.dumps({"mean_dim": grid.mean(1).tolist()}))
    out.append(json.dumps({"clamp": torch.clamp(grid, min=0.5).tolist()}))
    out.append(json.dumps({"clamp_both": grid.clamp(min=-1, max=4).tolist()}))
    out.append(json.dumps({"normalize": F.normalize(grid, p=2, dim=1).tolist()}))
    out.append(json.dumps({"argmax_rows": torch.argmax(grid, dim=-1).tolist()}))
    # mean pooling of sentence-transformers
    embeddings = logits.reshape(1, 3, 4)
    mask = (logits.reshape(1, 3, 4)[:, :, 0] > 0).float()
    expanded = mask.unsqueeze(-1).expand(embeddings.size()).float()
    pooled = torch.sum(embeddings * expanded, 1) / torch.clamp(expanded.sum(1), min=1e-9)
    out.append(json.dumps({"mean_pooling": pooled.tolist()}))
    out.append(json.dumps({"scaled": (logits * 100)[0, :3].tolist()}))
    out.append(json.dumps({"divided": (logits / 4)[0, :3].tolist()}))
    out.append(json.dumps({"shifted": (logits - logits.max())[0, :3].tolist()}))
    out.append(json.dumps({"sigmoid_fn": torch.sigmoid(logits)[0, :2].tolist()}))
    out.append(json.dumps({"log_softmax": F.log_softmax(logits, dim=-1)[0, :2].tolist()}))
    out.append(json.dumps({"dim": grid.dim()}))
    with torch.no_grad():
        out.append(json.dumps({"no_grad": logits.exp()[0, :2].tolist()}))
    return "[" + ", ".join(out) + "]"
