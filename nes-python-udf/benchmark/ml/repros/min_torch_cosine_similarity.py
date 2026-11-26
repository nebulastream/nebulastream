# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3]]
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-compare: json rtol=1e-6 atol=1e-7
# torch.nn.CosineSimilarity and torch.nn.functional.cosine_similarity of the torch shim: 1-D and 2-D inputs, dim 1, -1
# and 0, eps with a zero vector, and the module called as in the audio_speaker card code (with a 1-element Tensor
# as a truth value).
import json

import torch


def f(seed):
    a = torch.tensor([[float((i * 7 + seed) % 11) - 5.0 for i in range(6)] for _ in range(1)] +
                     [[float((i * 3 + seed * 5) % 13) - 6.0 for i in range(6)]], dtype=torch.float32)
    b = torch.tensor([[float((i * 5 + seed * 3) % 7) - 3.0 for i in range(6)],
                      [0.0, 0.0, 0.0, 0.0, 0.0, 0.0]], dtype=torch.float32)
    out = []
    out.append(torch.nn.functional.cosine_similarity(a, b, dim=1).tolist())
    out.append(torch.nn.functional.cosine_similarity(a, b, dim=-1).tolist())
    out.append(torch.nn.functional.cosine_similarity(a, b, dim=0).tolist())
    cos = torch.nn.CosineSimilarity(dim=-1)
    out.append([cos(a[0], b[0]).item()])
    out.append([1.0 if cos(a[0], a[0]) > 0.99 else 0.0])
    out.append(torch.nn.CosineSimilarity()(a, a).tolist())
    out.append(torch.nn.CosineSimilarity(dim=1, eps=1e-3)(a, b).tolist())
    return json.dumps(out)
