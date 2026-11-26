# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Whisper encoder + greedy decoding loop as ONE ONNX graph with an ONNX Loop node (used by prepare.py).

Input: log-mel features [1, 80, 3000]. Output: the generated token ids [1, MAX_NEW_TOKENS] as float32, padded with
<|endoftext|> after the end. The decoder prompt is <|startoftranscript|><|en|><|transcribe|><|notimestamps|>, as
WhisperForConditionalGeneration.generate(language="en", task="transcribe") builds it.

How the graph is made:
1. `EncoderCross` (the Hugging Face WhisperEncoder + the cross-attention key/value projections of every decoder layer)
   is exported with the TorchScript exporter: features -> cross [layers, 2, heads, 1500, head_dim].
2. `Step` (one decoder step with a fixed-size KV cache, the logits processors and the greedy choice) is exported the
   same way: (i, token, finished, cache, out, cross) -> (token, finished, cache, out).
3. `compose()` puts the step graph as the body of an ONNX Loop node after the encoder graph. The loop carries token,
   finished, cache and out; its condition is `not finished`, so it stops after <|endoftext|> (at most STEPS iterations).
   `cross` and the weights of the step are outer-scope values of the body.
(torch.jit.script of the whole loop + the TorchScript exporter fails: the shape inference of the exported Loop node
serializes the body with its weights inlined as constants and hits the protobuf limit of 2 GiB.)

`Step` re-implements the decoder of transformers' modeling_whisper.py (pre-LN decoder layers with self-attention,
cross-attention, GELU MLP; output projection tied to the token embedding) with the weights of the Hugging Face model:
- the self-attention KV cache has a fixed size [layers, 2, heads, STEPS, head_dim]; step i writes position i with a
  one-hot blend and masks the positions after i, so every tensor has a static shape;
- the logits processors of generate() for this configuration: suppress_tokens (always) and begin_suppress_tokens (at the
  first generated token) as an additive mask; the prompt tokens are forced; after <|endoftext|> the output stays
  <|endoftext|> (generate pads with pad_token_id = 50257).
"""

import onnx
import torch
import torch.nn.functional as F
from onnx import TensorProto, helper, numpy_helper

PROMPT = [50258, 50259, 50359, 50363]  # <|startoftranscript|> <|en|> <|transcribe|> <|notimestamps|>
EOS = 50257
NEG = torch.finfo(torch.float32).min


class DecoderLayer(torch.nn.Module):
    def __init__(self, layer, heads):
        super().__init__()
        self.layer = layer
        self.heads = heads
        self.d = layer.self_attn.q_proj.weight.shape[0]
        self.head_dim = self.d // heads
        self.scale = self.head_dim ** -0.5

    def split(self, x):
        # [1, n, d] -> [heads, n, head_dim]
        return x.reshape(-1, self.heads, self.head_dim).transpose(0, 1)

    def cross_kv(self, encoded):
        attention = self.layer.encoder_attn
        return torch.stack([self.split(attention.k_proj(encoded)), self.split(attention.v_proj(encoded))])

    def forward(self, h, cache, cross, onehot, mask):
        layer = self.layer
        # self-attention over the cache positions 0..i
        x = layer.self_attn_layer_norm(h)
        q = self.split(layer.self_attn.q_proj(x) * self.scale)
        keys = cache[0] * (1.0 - onehot) + self.split(layer.self_attn.k_proj(x)) * onehot
        values = cache[1] * (1.0 - onehot) + self.split(layer.self_attn.v_proj(x)) * onehot
        weights = torch.softmax(torch.matmul(q, keys.transpose(1, 2)) + mask, dim=-1)
        h = h + layer.self_attn.out_proj(torch.matmul(weights, values).transpose(0, 1).reshape(1, 1, self.d))
        # cross-attention over the encoder output
        x = layer.encoder_attn_layer_norm(h)
        q = self.split(layer.encoder_attn.q_proj(x) * self.scale)
        weights = torch.softmax(torch.matmul(q, cross[0].transpose(1, 2)), dim=-1)
        h = h + layer.encoder_attn.out_proj(torch.matmul(weights, cross[1]).transpose(0, 1).reshape(1, 1, self.d))
        # MLP
        x = layer.final_layer_norm(h)
        h = h + layer.fc2(F.gelu(layer.fc1(x)))
        return h, torch.stack([keys, values])


class EncoderCross(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.encoder = model.model.encoder
        self.layers = torch.nn.ModuleList([DecoderLayer(layer, model.config.decoder_attention_heads)
                                           for layer in model.model.decoder.layers])

    def forward(self, features):
        encoded = self.encoder(features).last_hidden_state
        return torch.stack([layer.cross_kv(encoded) for layer in self.layers])


class Step(torch.nn.Module):
    def __init__(self, model, max_new_tokens):
        super().__init__()
        config = model.config
        decoder = model.model.decoder
        self.d = config.d_model
        self.max_new = max_new_tokens
        self.steps = len(PROMPT) - 1 + max_new_tokens  # step i feeds token i and predicts token i + 1
        self.layers = torch.nn.ModuleList([DecoderLayer(layer, config.decoder_attention_heads) for layer in decoder.layers])
        self.embed_tokens = decoder.embed_tokens
        self.embed_positions = decoder.embed_positions
        self.layer_norm = decoder.layer_norm
        vocab = decoder.embed_tokens.weight.shape[0]
        suppress = torch.zeros(vocab)
        suppress[list(model.generation_config.suppress_tokens)] = NEG
        begin = torch.zeros(vocab)
        begin[list(model.generation_config.begin_suppress_tokens)] = NEG
        self.register_buffer("suppress", suppress)
        self.register_buffer("begin", begin)
        forced = torch.full((self.steps,), -1, dtype=torch.long)
        forced[: len(PROMPT) - 1] = torch.tensor(PROMPT[1:])
        self.register_buffer("forced", forced)
        self.register_buffer("positions", torch.arange(self.steps))
        self.register_buffer("out_positions", torch.arange(max_new_tokens))

    def initial_state(self):
        """token, finished, cache, out before the first step."""
        layer = self.layers[0]
        return (torch.tensor(PROMPT[0], dtype=torch.long), torch.tensor(False),
                torch.zeros(len(self.layers), 2, layer.heads, self.steps, layer.head_dim),
                torch.full((1, self.max_new), float(EOS)))

    def forward(self, i, token, finished, cache, out, cross):
        onehot = (self.positions == i).to(torch.float32).reshape(1, self.steps, 1)
        mask = torch.where(self.positions <= i, 0.0, NEG).to(torch.float32).reshape(1, 1, self.steps)
        h = (self.embed_tokens.weight[token] + self.embed_positions.weight[i]).reshape(1, 1, self.d)
        caches = []
        for j, layer in enumerate(self.layers):
            h, layer_cache = layer(h, cache[j], cross[j], onehot, mask)
            caches.append(layer_cache)
        h = self.layer_norm(h)
        first = (i == len(PROMPT) - 1).to(torch.float32)
        logits = F.linear(h.reshape(-1), self.embed_tokens.weight) + self.suppress + self.begin * first
        predicted = torch.argmax(logits)
        forced = self.forced[i]
        predicted = torch.where(forced >= 0, forced, predicted)
        predicted = torch.where(finished, torch.tensor(EOS, dtype=torch.long), predicted)
        write = (self.out_positions == i - (len(PROMPT) - 1)).reshape(1, self.max_new)
        out = torch.where(write, predicted.to(torch.float32), out)
        return predicted, finished | (predicted == EOS), torch.stack(caches), out


def generate(encoder_cross, step, features):
    """The loop in torch (reference of the ONNX Loop)."""
    cross = encoder_cross(features)
    token, finished, cache, out = step.initial_state()
    for i in range(step.steps):
        token, finished, cache, out = step(torch.tensor(i), token, finished, cache, out, cross)
        if finished:
            break
    return out


def export(encoder_cross, step, features, encoder_path, step_path):
    torch.onnx.export(encoder_cross, (features,), encoder_path, input_names=["features"], output_names=["cross"],
                      opset_version=17, dynamo=False)
    cross = encoder_cross(features)
    state = step.initial_state()
    torch.onnx.export(step, (torch.tensor(0), *state, cross), step_path,
                      input_names=["i", "token_in", "finished_in", "cache_in", "out_in", "cross"],
                      output_names=["token_out", "finished_out", "cache_out", "out_out"], opset_version=17, dynamo=False)


def compose(encoder_path, step_path, step, path):
    """encoder graph + Loop(step graph) -> one model: features [1, 80, 3000] -> tokens [1, max_new]."""
    encoder = onnx.load(encoder_path)
    body = onnx.load(step_path).graph
    graph = encoder.graph
    # the body's weights become outer-scope initializers; its graph inputs follow the Loop convention. All names of the
    # body get a prefix (a subgraph must not redefine a name of the outer graph), except its inputs/outputs and `cross`.
    keep = {value.name for value in body.input} | {value.name for value in body.output}
    rename = {init.name: "step." + init.name for init in body.initializer}
    for node in body.node:
        node.name = "step." + node.name
        for name in node.output:
            if name not in keep:
                rename[name] = "step." + name
        node.output[:] = [rename.get(name, name) for name in node.output]
    initializers = []
    for init in body.initializer:
        init.name = rename[init.name]
        initializers.append(init)
    del body.initializer[:]
    for node in body.node:
        node.input[:] = [rename.get(name, name) for name in node.input]
    names = [value.name for value in body.input]
    assert names == ["i", "token_in", "finished_in", "cache_in", "out_in", "cross"], names
    inputs = list(body.input)
    del body.input[:]
    cond_in = helper.make_tensor_value_info("cond_in", TensorProto.BOOL, [])
    body.input.extend([inputs[0], cond_in, *inputs[1:5]])  # cross: the outer value of the same name
    body.node.append(helper.make_node("Not", ["finished_out"], ["cond_out"]))
    outputs = list(body.output)
    del body.output[:]
    body.output.extend([helper.make_tensor_value_info("cond_out", TensorProto.BOOL, []), *outputs])
    del body.value_info[:]

    token, finished, cache, out = step.initial_state()
    graph.initializer.extend(initializers)
    graph.initializer.extend([
        numpy_helper.from_array(torch.tensor(step.steps).numpy(), "loop_max"),
        numpy_helper.from_array(torch.tensor(True).numpy(), "loop_cond"),
        numpy_helper.from_array(token.numpy(), "token_0"),
        numpy_helper.from_array(finished.numpy(), "finished_0"),
        numpy_helper.from_array(cache.numpy(), "cache_0"),
        numpy_helper.from_array(out.numpy(), "out_0"),
    ])
    graph.node.append(helper.make_node("Loop", ["loop_max", "loop_cond", "token_0", "finished_0", "cache_0", "out_0"],
                                       ["token_last", "finished_last", "cache_last", "tokens"], body=body))
    del graph.output[:]
    graph.output.extend([helper.make_tensor_value_info("tokens", TensorProto.FLOAT, [1, step.max_new])])
    onnx.checker.check_model(encoder)
    onnx.save(encoder, path)
