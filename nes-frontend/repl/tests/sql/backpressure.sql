-- The source emits 1000 rows per second, but every call takes 50 ms and a source has at most 16 calls in flight.
-- HTTP_SERVER is replaced with the url of tests/http_path_server.py, which answers with "<path>:<body>".
CREATE LOGICAL SOURCE ids(id UINT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR ids TYPE Generator SET(
       'ALL' as GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
       'CSV' as INPUT_FORMATTER."TYPE",
       60000 AS GENERATOR_SOURCE.MAX_RUNTIME_MS,
       'emit_rate 1000' AS GENERATOR_SOURCE.GENERATOR_RATE_CONFIG,
       1 AS GENERATOR_SOURCE.SEED,
       'SEQUENCE UINT64 0 2000 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA);
CREATE SINK responses(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('responses.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT id, HTTP_CALL('ping', 'HTTP_SERVER/slow?delay_ms=50') AS response FROM ids INTO responses;
