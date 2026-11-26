# codon-fuzz: entry=post args=VARSIZED,VARSIZED,BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-cased-distilled-squad level=port stage=post
# The question-answering pipeline's postprocess (transformers 4.57.6, defaults top_k=1, max_answer_len=15,
# align_to_words=True) without transformers: a softmax of the start and end logits over the context tokens, the score of a
# span is p(start) * p(end), the 12 best spans of at most 15 tokens are aligned to whole words, spans with the same text
# (ignoring case) add their scores, and the best one is the answer. The pipeline takes the words and character offsets
# from the fast tokenizer; here the slow tokenizer (lib/bert_wordpiece.py) tokenizes the context again and
# tokenize_with_offsets() finds its words in the context. The model outputs start_logits and end_logits come as two
# arguments (float32, one logit per token of the unpadded input).
import heapq
import json

import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_distilbert_base_cased_squad import VOCAB

MAX_SEQ_LEN = 384
MAX_ANSWER_LEN = 15
TOP_K = 1
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
basic = BasicTokenizer(do_lower_case=False)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def tokenize_with_offsets(text):
    """The tokens of the slow tokenizer, the word of each token, and the character span of each word in text."""
    tokens, token_words, word_spans = [], [], []
    position = 0
    for word in basic.tokenize(text):
        # The basic tokenizer drops whitespace and control characters: skip them in text.
        start = -1
        for char in word:
            while text[position] != char:
                position += 1
            if start < 0:
                start = position
            position += 1
        for piece in wordpiece.tokenize(word):
            tokens.append(piece)
            token_words.append(len(word_spans))
        word_spans.append((start, position))
    return tokens, token_words, word_spans


def softmax(x):
    exp = np.exp(x - x.max())
    return exp / exp.sum()


def post(question, context, start_logits, end_logits):
    question_length = sum(len(wordpiece.tokenize(word)) for word in basic.tokenize(question))
    tokens, token_words, word_spans = tokenize_with_offsets(context)
    # The context tokens in the model input: [CLS] question [SEP] context [SEP], truncated to MAX_SEQ_LEN.
    first = question_length + 2
    count = min(len(tokens), MAX_SEQ_LEN - 3 - question_length)
    start_values = np.frombuffer(start_logits, dtype=np.float32)
    end_values = np.frombuffer(end_logits, dtype=np.float32)
    # Softmax over the context tokens and [CLS]; [CLS] (the "no answer" token) then gets probability 0.
    start = softmax(np.concatenate((start_values[:1], start_values[first:first + count])))[1:]
    end = softmax(np.concatenate((end_values[:1], end_values[first:first + count])))[1:]

    spans = []
    for s in range(count):
        for e in range(s, min(s + MAX_ANSWER_LEN, count)):
            spans.append((float(start[s] * end[e]), s, e))

    answers = []
    for score, s, e in heapq.nlargest(TOP_K * 2 + 10, spans):
        # Align to words: from the start of the first token's word to the end of the last token's word.
        start_index = word_spans[token_words[s]][0]
        end_index = word_spans[token_words[e]][1]
        target = context[start_index:end_index]
        for answer in answers:
            if answer["answer"].lower() == target.lower():
                answer["score"] += score
                break
        else:
            answers.append({"score": score, "start": start_index, "end": end_index, "answer": target})
    answers.sort(key=lambda answer: answer["score"], reverse=True)
    return json.dumps(answers[0])
