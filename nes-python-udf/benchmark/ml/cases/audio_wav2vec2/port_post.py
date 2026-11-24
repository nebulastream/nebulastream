# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# ml-case: model=facebook/wav2vec2-base-960h level=port stage=post
# The model card's argmax and processor.batch_decode without torch and transformers: CTC greedy decoding as
# Wav2Vec2CTCTokenizer.convert_tokens_to_string does it (group repeated tokens, drop the pad token, which is the CTC
# blank, replace the word delimiter "|" by a space, join, strip). The vocabulary is vocab.json of the model (prepare.py
# checks it).
import numpy as np

VOCAB = ["<pad>", "<s>", "</s>", "<unk>", "|", "E", "T", "A", "O", "N", "I", "H", "S", "R", "D", "L", "U", "M", "W", "C",
         "F", "G", "Y", "P", "B", "V", "K", "'", "X", "J", "Q", "Z"]
PAD = 0
WORD_DELIMITER = 4


def post(data):
    logits = np.frombuffer(data, dtype=np.float32).reshape(-1, len(VOCAB))
    predicted_ids = logits.argmax(axis=-1)
    chars = []
    previous = -1
    for index in predicted_ids:
        token = int(index)
        if token != previous and token != PAD:
            chars.append(" " if token == WORD_DELIMITER else VOCAB[token])
        previous = token
    return "".join(chars).strip()
