-- HTTP_SERVER is replaced with the url of tests/http_path_server.py, which answers with "<path>:<body>".
CREATE LOGICAL SOURCE texts(id UINT64 NOT NULL, data VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR texts TYPE File SET('tests/testdata/texts.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE LOGICAL SOURCE ids(id UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR ids TYPE Generator SET(
       'ALL' as GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
       'CSV' as INPUT_FORMATTER."TYPE",
       10000 AS GENERATOR_SOURCE.MAX_RUNTIME_MS,
       'emit_rate 100' AS GENERATOR_SOURCE.GENERATOR_RATE_CONFIG,
       1 AS GENERATOR_SOURCE.SEED,
       'SEQUENCE UINT64 0 30 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA);
CREATE LOGICAL SOURCE typed_http(id UINT64 NOT NULL, body VARSIZED NOT NULL, timeout_ms UINT16 NOT NULL);
CREATE PHYSICAL SOURCE FOR typed_http TYPE File SET('tests/testdata/typed_http.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE SINK computed(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('computed.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK nested(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('nested.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK mixed(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('mixed.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK generatedResponses(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('responses.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK typedHttpResults(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('typed_http.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK occurrences(id UINT64 NOT NULL, dup_a VARSIZED NOT NULL, dup_b VARSIZED NOT NULL, shared_a VARSIZED NOT NULL, shared_b VARSIZED NOT NULL) TYPE File SET('occurrences.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK barrier(id UINT64 NOT NULL, original UINT64 NOT NULL) TYPE File SET('barrier.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
-- A forwarded field, a computed argument, and sync work on the result.
SELECT id, CONCAT(HTTP_CALL(CONCAT(data, '!'), 'HTTP_SERVER/echo'), '?') AS response FROM texts INTO computed;
-- Nested calls: two async stages with sync work in between.
SELECT id, HTTP_CALL(CONCAT(HTTP_CALL(data, 'HTTP_SERVER/nested-a'), '-'), 'HTTP_SERVER/nested-b') AS response FROM texts INTO nested;
-- Two async functions in one stage.
SELECT id, CONCAT(ASYNC_DELAY(data, 10), HTTP_CALL(data, 'HTTP_SERVER/echo')) AS response FROM texts INTO mixed;
-- Per-row generated URLs select one of three endpoints.
SELECT id, HTTP_CALL('ping', Conditional(id % 3 = 0, 'HTTP_SERVER/a', id % 3 = 1, 'HTTP_SERVER/b', 'HTTP_SERVER/c')) AS response FROM ids INTO generatedResponses;
-- Per-row computed integer timeout from a typed input field.
SELECT id, HTTP_CALL(body, 'HTTP_SERVER/echo', timeout_ms + 1) AS response FROM typed_http INTO typedHttpResults;
-- Duplicate syntactic calls fire twice per row, while a projected subquery result reused twice fires once.
SELECT id,
       HTTP_CALL(data, 'HTTP_SERVER/occ-dup') AS dup_a,
       HTTP_CALL(data, 'HTTP_SERVER/occ-dup') AS dup_b,
       shared AS shared_a,
       shared AS shared_b
FROM (SELECT id, data, HTTP_CALL(data, 'HTTP_SERVER/occ-shared') AS shared FROM texts) INTO occurrences;
-- An outer filter does not suppress discarded async side effects, and an overwritten input alias crosses handoff intact.
SELECT id, original
FROM (SELECT id + UINT64(10) AS id, id AS original, HTTP_CALL(data, 'HTTP_SERVER/occ-barrier') AS discarded FROM texts)
WHERE id = 11 INTO barrier;
