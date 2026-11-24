# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["hello world"], [""], ["Grüße aus München"], ["a"], ["ab"], ["abc"], ["{\"k\": [1, 2]}"], ["x" ]]
import base64
import hashlib
import json
import logging

logger = logging.getLogger(__name__)


def udf(s):
    raw = s.encode()
    parts = []
    encoded = base64.b64encode(raw)
    parts.append(encoded.decode())
    parts.append(base64.b64decode(encoded).decode())
    parts.append(base64.b64decode(encoded.decode()).decode())
    parts.append(base64.urlsafe_b64encode(raw + b"\xff\xfe").decode())
    parts.append(base64.b32encode(raw).decode())
    parts.append(base64.b32decode(base64.b32encode(raw)).decode())
    parts.append(base64.b16encode(raw).decode())
    parts.append(base64.b64decode("aGVs bG8=\n").decode())
    try:
        base64.b64decode("abc")
    except ValueError as e:
        parts.append("err " + str(e))
    for name in ("md5", "sha1", "sha224", "sha256", "sha384", "sha512", "sha3_224", "sha3_256", "sha3_384", "sha3_512"):
        parts.append(hashlib.new(name, raw).hexdigest())
    h = hashlib.sha256()
    h.update(raw)
    h.update(b"!" * 200)
    parts.append(h.hexdigest())
    parts.append(hashlib.md5(raw * 30).hexdigest())
    parts.append(hashlib.sha3_512(raw * 40).hexdigest())
    parts.append(str(hashlib.sha1(raw).digest_size))
    parts.append(bytes.fromhex("8f2c 1e6b").hex())
    logger.info("value %s", s)
    logging.debug("ignored")
    if s.startswith("{"):
        parts.append(str(json.loads(encoded and base64.b64decode(encoded))))
    return " | ".join(parts)
