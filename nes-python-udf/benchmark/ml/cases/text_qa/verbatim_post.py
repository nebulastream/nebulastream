# codon-fuzz: entry=post args=VARSIZED,VARSIZED,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-cased-distilled-squad level=verbatim stage=post
# Source: model card (https://huggingface.co/distilbert/distilbert-base-cased-distilled-squad), "How to Get Started":
#   result = question_answerer(question=..., context=context); result['answer'], result['score'], result['start'], result['end']
# The question-answering pipeline was removed in transformers 5. This file is its postprocess() (transformers 4.57.6,
# pipelines/question_answering.py, fast-tokenizer branch, defaults top_k=1, max_answer_len=15, align_to_words=True), with
# get_answer() and get_indices() as functions. select_starts_ends() (softmax of the start and end logits over the context,
# score = p(start) * p(end), spans of at most 15 tokens) is still in transformers 5, in document_question_answering.py.
# Wrapper: the post UDF takes the question, the context and the two model outputs start_logits and end_logits (float32
# bytes, one logit per token of the unpadded input), as a query does with post(question, context, start_logits, end_logits)
# over MODEL_INFERENCE(model, input_ids, attention_mask). postprocess() needs what
# preprocess() gives (p_mask, attention mask, the tokenizer's encoding): the wrapper tokenizes again as preprocess() does
# and puts the logits of MODEL_INFERENCE in place of the model call. The result is the answer dict as JSON.
import json

import numpy as np
import torch
from transformers import AutoTokenizer
from transformers.pipelines.document_question_answering import select_starts_ends

tokenizer = AutoTokenizer.from_pretrained("distilbert/distilbert-base-cased-distilled-squad")

max_seq_len = min(tokenizer.model_max_length, 384)
doc_stride = min(max_seq_len // 2, 128)


def get_answer(answers, target):
    for answer in answers:
        if answer["answer"].lower() == target.lower():
            return answer
    return None


def get_indices(enc, s, e, sequence_index, align_to_words):
    if align_to_words:
        try:
            start_word = enc.token_to_word(s)
            end_word = enc.token_to_word(e)
            start_index = enc.word_to_chars(start_word, sequence_index=sequence_index)[0]
            end_index = enc.word_to_chars(end_word, sequence_index=sequence_index)[1]
        except Exception:
            # Some tokenizers don't really handle words. Keep to offsets then.
            start_index = enc.offsets[s][0]
            end_index = enc.offsets[e][1]
    else:
        start_index = enc.offsets[s][0]
        end_index = enc.offsets[e][1]
    return start_index, end_index


def post(question, context, start_logits, end_logits, top_k=1, handle_impossible_answer=False, max_answer_len=15, align_to_words=True):
    # Wrapper: preprocess() for the first window: the tokenizer call, p_mask with the CLS token kept
    question_first = tokenizer.padding_side == "right"
    encoded_inputs = tokenizer(
        text=question if question_first else context,
        text_pair=context if question_first else question,
        padding="do_not_pad",
        truncation="only_second" if question_first else "only_first",
        max_length=max_seq_len,
        stride=doc_stride,
        return_token_type_ids=True,
        return_overflowing_tokens=True,
        return_offsets_mapping=True,
        return_special_tokens_mask=True,
    )
    span_id = 0  # Wrapper
    p_mask = [tok != 1 if question_first else 0 for tok in encoded_inputs.sequence_ids(span_id)]
    input_ids_span_idx = encoded_inputs["input_ids"][span_id]
    if tokenizer.cls_token_id is not None:
        cls_indices = np.nonzero(np.array(input_ids_span_idx) == tokenizer.cls_token_id)[0]
        for cls_index in cls_indices:
            p_mask[cls_index] = 0
    # Wrapper: the model outputs of _forward(), with the logits of MODEL_INFERENCE
    output = {"start": torch.frombuffer(bytearray(start_logits), dtype=torch.float32).reshape(1, -1),
              "end": torch.frombuffer(bytearray(end_logits), dtype=torch.float32).reshape(1, -1), "p_mask": p_mask, "encoding": encoded_inputs[span_id],
              "attention_mask": torch.tensor([encoded_inputs["attention_mask"][span_id]])}

    # postprocess()
    min_null_score = 1000000  # large and positive
    answers = []
    start_ = output["start"]
    end_ = output["end"]
    p_mask = output["p_mask"]
    attention_mask = output["attention_mask"].numpy() if output.get("attention_mask", None) is not None else None

    pre_topk = top_k * 2 + 10 if align_to_words else top_k  # Some candidates may be deleted if we align to words
    starts, ends, scores, min_null_score = select_starts_ends(
        start_, end_, p_mask, attention_mask, min_null_score, pre_topk, handle_impossible_answer, max_answer_len
    )

    # Convert the answer (tokens) back to the original text
    enc = output["encoding"]
    offset = 0  # padding on the right
    sequence_index = 1 if question_first else 0
    for s, e, score in zip(starts, ends, scores):
        s = s - offset
        e = e - offset

        start_index, end_index = get_indices(enc, s, e, sequence_index, align_to_words)

        target_answer = context[start_index:end_index]
        answer = get_answer(answers, target_answer)

        if answer:
            answer["score"] += score.item()
        else:
            answers.append(
                {
                    "score": score.item(),
                    "start": start_index,
                    "end": end_index,
                    "answer": context[start_index:end_index],
                }
            )

    if handle_impossible_answer:
        answers.append({"score": min_null_score, "start": 0, "end": 0, "answer": ""})
    answers = sorted(answers, key=lambda x: x["score"], reverse=True)[:top_k]
    return json.dumps(answers[0])  # Wrapper: top_k=1 gives the answer dict
