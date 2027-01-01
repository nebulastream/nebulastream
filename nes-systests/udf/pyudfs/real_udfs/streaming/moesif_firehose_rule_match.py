# codon-fuzz: entry=case_entry args=VARSIZED,VARSIZED,VARSIZED,VARSIZED,BOOLEAN returns=BOOLEAN
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["{\"request\": {\"verb\": \"GET\", \"uri\": \"https://api.acme.io/v1/orders?limit=20\", \"headers\": {\"User-Agent\": \"okhttp/4.12.0\"}}, \"response\": {\"status\": 200, \"time\": 124}}", "response.status", "equals", "\"200\"", false], ["{\"request\": {\"verb\": \"POST\", \"uri\": \"https://api.acme.io/v1/payments\", \"headers\": {\"User-Agent\": \"Mozilla/5.0 (iPhone)\"}}, \"response\": {\"status\": 502, \"time\": 30001}}", "response.status", "between", "[500, 599]", false], ["{\"request\": {\"verb\": \"GET\", \"uri\": \"https://api.acme.io/v1/health\", \"headers\": {\"User-Agent\": \"ELB-HealthChecker/2.0\"}}, \"response\": {\"status\": 200, \"time\": 3}}", "request.headers.user-agent", "contains", "\"healthchecker\"", true], ["{\"request\": {\"verb\": \"DELETE\", \"uri\": \"https://api.acme.io/v1/users/77\"}, \"response\": {\"status\": 204, \"time\": 88}}", "REQUEST.Verb", "in", "[\"POST\", \"put\", \"delete\"]", true], ["{\"request\": {\"verb\": \"GET\", \"uri\": \"https://api.acme.io/v1/search?q=shoes\"}, \"response\": {\"status\": 200, \"time\": 1450}}", "response.time", "gt", "1000", false], ["{\"request\": {\"verb\": \"GET\", \"uri\": \"https://api.acme.io/v1/items\"}, \"response\": {\"status\": 200, \"body\": {\"items\": [{\"id\": \"sku-1\"}, {\"id\": \"sku-2\"}]}}}", "response.body.items.0.id", "not_equals", "\"sku-1\"", false], ["{\"user_id\": \"u-1042\", \"company_id\": \"acme\", \"metadata\": {\"plan\": \"enterprise\", \"trial\": false}}", "metadata.trial", "equals", "false", false], ["{\"user_id\": \"u-2201\", \"metadata\": {\"plan\": \"free\", \"seats\": 7}}", "metadata.seats", "lte", "\"5\"", false], ["{\"request\": {\"verb\": \"GET\", \"uri\": \"https://api.acme.io/v1/health\", \"headers\": {\"User-Agent\": \"ELB-HealthChecker/2.0\"}}, \"response\": {\"status\": 200, \"time\": 2}}", "request.headers.User-Agent", "contains", "\"healthchecker\"", false], ["{\"request\": {\"verb\": \"PUT\", \"uri\": \"https://api.acme.io/v1/carts/9\"}, \"response\": {\"status\": 404, \"time\": 41}}", "response.status", "equals", "\"200\"", false]]
# real-udf: origin=streaming id=moesif_firehose_rule_match requires= wrapped=1 ported=1
# Ported: 27 lines replaced by 39, in four steps, because each Codon rejection hid the next one.
# Ported: (1) The MISSING = object() sentinel became json.loads("null"), because Codon cannot unify object with a JSON
# Ported: value. An absent path now looks like a JSON null; no sample row has a path that does not resolve.
# Ported: (2) The OPERATORS dict of lambdas became the if chain _apply, because Codon cannot index a dict of
# Ported: different lambda types with a run-time key. The regex operator raises KeyError, as no rule gives a pattern.
# Ported: (3) _text no longer rebinds value to a str, and tests bool with isinstance.
# Ported: (4) `value is None` became `value == None` in _text and _number: for Codon a JSON null is a Value, not None.
# Wrapper: case_entry reads the event and the condition value from JSON text, resolves the dotted path with get_path and
# Wrapper: applies the operator. The sample paths all resolve and no row uses the regex operator (it needs a compiled
# Wrapper: pattern from the rule loader).
# Imports: the original module's imports.

import json
import re

# Source: https://github.com/Moesif/moesif-firehose-transform-lambda/blob/46a07ec24b2a2dc287f1b8eab3fbe0532e8e5ed4/lambda_function.py#L225-L282
# Repository: https://github.com/Moesif/moesif-firehose-transform-lambda (commit 46a07ec24b2a2dc287f1b8eab3fbe0532e8e5ed4)
# License: Apache-2.0
# System: AWS Lambda (Kinesis/Firehose)
# Copied verbatim (dedented when nested), except the lines in "Ported"; imports of the original module are not repeated.


def _apply(operator, value, ignore_case, a):
    if operator == "equals":
        return _equals(a, value, ignore_case)
    if operator == "not_equals":
        return not _equals(a, value, ignore_case)
    if operator == "in":
        return any(_equals(a, v, ignore_case) for v in value)
    if operator == "not_in":
        return not any(_equals(a, v, ignore_case) for v in value)
    if operator == "contains":
        return _text(value, ignore_case) in _text(a, ignore_case)
    if operator == "gt":
        return _compare(a, value, lambda x, y: x > y)
    if operator == "gte":
        return _compare(a, value, lambda x, y: x >= y)
    if operator == "lt":
        return _compare(a, value, lambda x, y: x < y)
    if operator == "lte":
        return _compare(a, value, lambda x, y: x <= y)
    if operator == "between":
        return _between(a, value)
    if operator == "exists":
        return True   # Presence is checked before dispatch
    if operator == "not_exists":
        return False
    raise KeyError(operator)


def get_path(payload, path):
    """Resolve a dotted path. Keys match exactly first, then case-insensitively."""
    current = payload
    for segment in path.split("."):
        if isinstance(current, dict):
            if segment in current:
                current = current[segment]
                continue
            key = next((k for k in current
                        if isinstance(k, str) and k.casefold() == segment.casefold()), None)
            if key is None:
                return json.loads("null")
            current = current[key]
        elif isinstance(current, list):
            try:
                current = current[int(segment)]
            except (ValueError, IndexError):
                return json.loads("null")
        else:
            return json.loads("null")
    return current


def _number(value):
    """Float, or None if not numeric. Booleans are not treated as numbers."""
    if isinstance(value, bool) or value == None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _text(value, ignore_case):
    if value == None:
        text = "null"  # Compare using JSON spelling: true/false/null
    elif isinstance(value, bool):
        text = json.dumps(value)
    else:
        text = str(value)
    return text.casefold() if ignore_case else text


def _equals(actual, expected, ignore_case):
    left, right = _number(actual), _number(expected)
    if left is not None and right is not None:
        return left == right  # Numeric when both sides are numeric: 200 matches "200"
    return _text(actual, ignore_case) == _text(expected, ignore_case)


def _compare(actual, expected, test):
    left, right = _number(actual), _number(expected)
    return left is not None and right is not None and test(left, right)


def _between(actual, bounds):
    value, low, high = _number(actual), _number(bounds[0]), _number(bounds[1])
    if value is None or low is None or high is None:
        return False
    low, high = min(low, high), max(low, high)
    return low <= value <= high  # Inclusive, so [200, 299] covers all 2xx


def case_entry(event_json, path, operator, value_json, ignore_case):
    actual = get_path(json.loads(event_json), path)
    return _apply(operator, json.loads(value_json), ignore_case, actual)
