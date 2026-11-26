# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=verbatim stage=post
# Source: model card (https://huggingface.co/MoritzLaurer/deberta-v3-base-zeroshot-v2.0), "How to use the models":
# zeroshot_classifier(text, classes_verbalized, hypothesis_template=hypothesis_template, multi_label=False), and the
# zero-shot-classification pipeline that it calls (transformers 5.24.1, pipelines/zero_shot_classification.py):
# postprocess() and the entailment_id property, copied below.
# Wrapper: the logits of all pairs arrive as one float32 tensor [1, len(classes_verbalized), 2]; config.json's label2id and
# the candidate labels are globals; the result is the pipeline's dict as JSON, without "sequence" (the input text, which
# the query has).
import json

import numpy as np

classes_verbalized = ["politics", "economy", "entertainment", "environment", "sports"]  # Wrapper: from verbatim_pre
LABEL2ID = {"entailment": 0, "not_entailment": 1}  # Wrapper: config.json's label2id as a global
multi_label = False  # Wrapper: the model card's argument


def entailment_id():  # Wrapper: was the property self.entailment_id, with self.model.config.label2id
    for label, ind in LABEL2ID.items():
        if label.lower().startswith("entail"):
            return ind
    return -1


def post(data):
    candidate_labels = classes_verbalized  # Wrapper: was [outputs["candidate_label"] for outputs in model_outputs]
    # Wrapper: was np.concatenate([output["logits"].float().numpy() for output in model_outputs])
    logits = np.frombuffer(data, dtype=np.float32).reshape(len(candidate_labels), -1)
    N = logits.shape[0]
    n = len(candidate_labels)
    num_sequences = N // n
    reshaped_outputs = logits.reshape((num_sequences, n, -1))

    if multi_label or len(candidate_labels) == 1:
        # softmax over the entailment vs. contradiction dim for each label independently
        entailment_id_ = entailment_id()  # Wrapper: was entailment_id = self.entailment_id
        contradiction_id = -1 if entailment_id_ == 0 else 0
        entail_contr_logits = reshaped_outputs[..., [contradiction_id, entailment_id_]]
        scores = np.exp(entail_contr_logits) / np.exp(entail_contr_logits).sum(-1, keepdims=True)
        scores = scores[..., 1]
    else:
        # softmax the "entailment" logits over all candidate labels
        entail_logits = reshaped_outputs[..., entailment_id()]  # Wrapper: was self.entailment_id
        scores = np.exp(entail_logits) / np.exp(entail_logits).sum(-1, keepdims=True)

    top_inds = list(reversed(scores[0].argsort()))
    return json.dumps({  # Wrapper: json.dumps
        # Wrapper: without "sequence": sequences[0]
        "labels": [candidate_labels[i] for i in top_inds],
        "scores": scores[0, top_inds].tolist(),
    })
