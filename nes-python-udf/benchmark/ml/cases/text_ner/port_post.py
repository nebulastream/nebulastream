# codon-fuzz: entry=post args=VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=dslim/bert-base-NER level=port stage=post
# The token-classification pipeline's postprocess with aggregation_strategy="simple" without transformers: softmax,
# aggregate() and group_entities()/group_sub_entities()/get_tag() copied from transformers/pipelines/token_classification.py
# (methods made functions), and convert_tokens_to_string() as the fast tokenizer's WordPiece decoder does it (tokenizers,
# decoders/wordpiece.rs, with transformers' clean_up_tokenization). The pipeline takes the token offsets from the fast
# tokenizer; here the slow tokenizer (lib/bert_wordpiece.py) tokenizes the text again and tokenize_with_offsets() finds the
# offsets of its tokens in the text. The logits are [1, L, 9] float32 for the L unpadded tokens of pre (L is at most 512).
import json

import numpy as np

from bert_wordpiece import BasicTokenizer, WordpieceTokenizer
from vocab_dslim_bert_base_ner import VOCAB

MAX_LENGTH = 512
TOKENS = VOCAB.split("\n")
IDS = {token: index for index, token in enumerate(TOKENS)}
ID2LABEL = {0: "O", 1: "B-MISC", 2: "I-MISC", 3: "B-PER", 4: "I-PER", 5: "B-ORG", 6: "I-ORG", 7: "B-LOC", 8: "I-LOC"}
basic = BasicTokenizer(do_lower_case=False)
wordpiece = WordpieceTokenizer(vocab=IDS, unk_token="[UNK]")


def tokenize_with_offsets(text):
    """The tokens of the slow tokenizer and their character offsets in text (the fast tokenizer's offset_mapping)."""
    tokens, offsets = [], []
    position = 0
    for word in basic.tokenize(text):
        # The basic tokenizer drops whitespace and control characters: skip them in text.
        chars = []
        for char in word:
            while text[position] != char:
                position += 1
            chars.append(position)
            position += 1
        pieces = wordpiece.tokenize(word)
        if pieces == ["[UNK]"]:
            tokens.append("[UNK]")
            offsets.append((chars[0], chars[-1] + 1))
            continue
        index = 0
        for piece in pieces:
            length = len(piece) - 2 if piece.startswith("##") else len(piece)
            tokens.append(piece)
            offsets.append((chars[index], chars[index + length - 1] + 1))
            index += length
    return tokens, offsets


def clean_up_tokenization(text):
    text = (
        text.replace(" .", ".")
        .replace(" ?", "?")
        .replace(" !", "!")
        .replace(" ,", ",")
        .replace(" ' ", "'")
        .replace(" n't", "n't")
        .replace(" 'm", "'m")
        .replace(" 's", "'s")
        .replace(" 've", "'ve")
        .replace(" 're", "'re")
    )
    return text


def convert_tokens_to_string(tokens):
    # The WordPiece decoder: a "##" piece joins the previous token, other tokens get a space; cleanup is per token.
    parts = []
    for i, token in enumerate(tokens):
        if i != 0:
            token = token[2:] if token.startswith("##") else " " + token
        parts.append(clean_up_tokenization(token))
    return "".join(parts)


def group_sub_entities(entities):
    """
    Group together the adjacent tokens with the same entity predicted.

    Args:
        entities (`dict`): The entities predicted by the pipeline.
    """
    # Get the first entity in the entity group
    entity = entities[0]["entity"].split("-", 1)[-1]
    scores = np.nanmean([entity["score"] for entity in entities])
    tokens = [entity["word"] for entity in entities]

    entity_group = {
        "entity_group": entity,
        "score": np.mean(scores),
        "word": convert_tokens_to_string(tokens),
        "start": entities[0]["start"],
        "end": entities[-1]["end"],
    }
    return entity_group


def get_tag(entity_name):
    if entity_name.startswith("B-"):
        bi = "B"
        tag = entity_name[2:]
    elif entity_name.startswith("I-"):
        bi = "I"
        tag = entity_name[2:]
    else:
        # It's not in B-, I- format
        # Default to I- for continuation.
        bi = "I"
        tag = entity_name
    return bi, tag


def group_entities(entities):
    """
    Find and group together the adjacent tokens with the same entity predicted.

    Args:
        entities (`dict`): The entities predicted by the pipeline.
    """

    entity_groups = []
    entity_group_disagg = []

    for entity in entities:
        if not entity_group_disagg:
            entity_group_disagg.append(entity)
            continue

        # If the current entity is similar and adjacent to the previous entity,
        # append it to the disaggregated entity group
        # The split is meant to account for the "B" and "I" prefixes
        # Shouldn't merge if both entities are B-type
        bi, tag = get_tag(entity["entity"])
        last_bi, last_tag = get_tag(entity_group_disagg[-1]["entity"])

        if tag == last_tag and bi != "B":
            # Modify subword type to be previous_type
            entity_group_disagg.append(entity)
        else:
            # If the current entity is different from the previous entity
            # aggregate the disaggregated entity group
            entity_groups.append(group_sub_entities(entity_group_disagg))
            entity_group_disagg = [entity]
    if entity_group_disagg:
        # it's the last entity, add it to the entity groups
        entity_groups.append(group_sub_entities(entity_group_disagg))

    return entity_groups


def post(text, data):
    tokens, offsets = tokenize_with_offsets(text)
    tokens, offsets = tokens[: MAX_LENGTH - 2], offsets[: MAX_LENGTH - 2]
    logits = np.frombuffer(data, dtype=np.float32).reshape(-1, len(ID2LABEL))
    maxes = np.max(logits, axis=-1, keepdims=True)
    shifted_exp = np.exp(logits - maxes)
    scores = shifted_exp / shifted_exp.sum(axis=-1, keepdims=True)
    # aggregate() with SIMPLE; the special tokens ([CLS] at 0, [SEP] at the end) are left out as in gather_pre_entities().
    entities = []
    for idx, token in enumerate(tokens):
        token_scores = scores[idx + 1]
        entity_idx = int(token_scores.argmax())
        start, end = offsets[idx]
        entities.append({
            "entity": ID2LABEL[entity_idx],
            "score": token_scores[entity_idx],
            "index": idx + 1,
            "word": text[start:end] if token == "[UNK]" else token,
            "start": start,
            "end": end,
        })
    grouped_entities = group_entities(entities)
    # Filter anything that is in ignore_labels (["O"])
    result = [entity for entity in grouped_entities if entity["entity_group"] != "O"]
    return json.dumps([dict(entity, score=float(entity["score"])) for entity in result])
