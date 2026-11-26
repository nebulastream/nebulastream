# text_minilm

Model: `sentence-transformers/all-MiniLM-L6-v2` (sentence embeddings, 384 values).

## Export

- `prepare.py` runs with `$ML_PYTHON` (env.sh has sentence-transformers now).
- `model.onnx` is a stock export, as optimum's feature-extraction export makes it: the inputs and the output of
  `BertModel` with their own names and dynamic batch and sequence axes.
- Inputs: `input_ids`, `attention_mask`, `token_type_ids`, int64 `[batch, sequence]` (optimum's order).
- Output: `last_hidden_state`, float32 `[batch, sequence, 384]`. For one row: `[1, L, 384]`, L unpadded tokens.
  `BertModel` also gives `pooler_output`. The model card and sentence-transformers do not use it, and optimum's
  export leaves it out. The export leaves it out too.
- Removed wrapper: before, the model took one float32 tensor `[1, 256]` (ids and mask, padded to 128), cast it to int64,
  and appended the attention mask to the embeddings as a 385th channel (`[1, 128, 385]`).
- What remains: `prepare.py` exports `KeywordCall(model)`, a module that calls `BertModel` with keyword arguments and
  returns `last_hidden_state`. The ONNX inputs and output are the model's own. The module is necessary because
  `torch.onnx.export` (TorchScript) of `BertModel` itself fails in transformers 5.24.1: the tracer gives `forward` its
  parameters up to `use_cache` as positional values, and a transformers decorator passes `use_cache` once more
  (`got multiple values for argument 'use_cache'`). The models with a task head (text_ner, text_fillmask) have no
  `use_cache` parameter and export without it.
- ONNX size: 90 MB. onnxruntime, 1 thread: about 8 ms per call for 7 tokens, 190 ms for 392 tokens (shared machine).
- One row of `inputs/post.jsonl` is about 10 kB per token (1.0 MB for 13 rows, before: 3.4 MB).
- The vocabulary is the bert-base-uncased vocabulary of text_sst2. `prepare.py` checks this and uses
  `generated/vocab_bert_base_uncased.py`.

## UDFs and model.json

- `pre(text)`: the token ids as int64 bytes. The model card's `padding=True` pads to the longest sentence, so one
  sentence is not padded. `truncation=True` truncates to the tokenizer's `model_max_length`, 512 (before: 128). The
  model card says that sentence-transformers truncates at 256 word pieces. The UDFs follow the transformers code of the
  model card.
- `mask(input_ids)`: one int64 1 per id. `token_types(input_ids)`: one int64 0 per id.
- `post(last_hidden_state, attention_mask)`, `args=BYTES,BYTES`: the model output and the `attention_mask` field, which
  MODEL_INFERENCE passes through. The model card's `mean_pooling` gets them unchanged. `inputs/post.jsonl` rows are
  `[{"b64": last_hidden_state}, {"b64": attention_mask}]`.
- `model.json`: the three inputs from `pre($0)`, `mask(input_ids)`, `token_types(input_ids)`, output
  `last_hidden_state`, `post(last_hidden_state, attention_mask)`.
- A temporary systest query with the port UDFs and these fields passed on 3 rows (one with 392 tokens).

## Agreement (CPython)

- ONNX vs torch: max abs diff of last_hidden_state 3.1e-6.
- The official pipeline is `SentenceTransformer.encode` with `max_seq_length = 512`, as the UDFs.
- Pipeline vs pre + ONNX + verbatim post: 13 of 13 agree (rtol 1e-4, atol 1e-5). The minimum cosine is 1.0000000.
- Port vs verbatim: the model inputs are the same on 13 of 13 (bit-exact). Post agrees on 13 of 13 (rtol 1e-5,
  atol 1e-6).
- The long input has 392 tokens. Before, the UDFs truncated it at 128. No input has more than 510 word pieces.

## Codon (codon_diff)

| UDF | Status | First error |
|---|---|---|
| verbatim_pre | reject | `no module named 'transformers'` (verbatim_pre.py:13) |
| verbatim_post | ok | (torch shim: `torch.frombuffer`, `F.normalize`) |
| port_pre | ok (E125) | |
| port_post | ok | after one `# NES:` change, see below |

Codon reports line numbers one higher than the file. The table gives the file lines.

In the pre files, codon_diff runs only the entry `pre`.

Size: port_pre 20 code lines, port_post 12 code lines. Lines changed in copied library code: 0.

Change for Codon in the port (`# NES:`): port_post.py:29. `json.dumps(x.tolist())` became
`json.dumps([float(v) for v in x])`. Before the change, all 13 rows gave
`ERROR Object of type float32 is not JSON serializable`.

## Codon gaps

- `ndarray.tolist()` of a float32 array keeps float32 items, and `json.dumps` rejects them (port_post.py:29, before the change).
- A `None` default parameter that the function rebinds to a list (`if never_split is None: never_split = []`)
  (lib/bert_wordpiece.py:103). Fixed in E125 (Codon fork branch nes-none-default): the None-default rewrite, narrowing after `if x is None: break`,
membership in a `Set[NoneType]`, and `x is not False` for a value that is always `None`. The 4 changes below are no longer necessary.

Behind the first port_pre gap (exploration on a copy in /tmp, not in the repository), port_pre needs 4 more changes.
With them, Codon gives the same tensors as CPython on 13 of 13 rows:

- `set(never_split)` and `never_split.union(set(never_split))` with a `None`-typed parameter (lib/bert_wordpiece.py:105, 120).
  Fix: `self.never_split = set[str]()` and `never_split = self.never_split`.
- `self.strip_accents is not False` when `strip_accents` is `None` (lib/bert_wordpiece.py:139). Fix at the call site:
  `BasicTokenizer(do_lower_case=True, strip_accents=True)`. For the uncased tokenizer, this does the same as `None`.
- `cur_substr = None`, then a `str` (lib/bert_wordpiece.py:267). The list becomes `List[Optional[str]]` and
  `output_tokens.extend(sub_tokens)` fails (line 285). Fix: `cur_substr = ""` and `if not cur_substr:`.
