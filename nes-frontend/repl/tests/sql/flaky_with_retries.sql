-- Omitted retries default to zero and fail on the first 500; explicit per-row integer expressions retry until success.
-- HTTP_SERVER is replaced with the url of tests/http_path_server.py.
CREATE LOGICAL SOURCE texts(id UINT64 NOT NULL, data VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR texts TYPE File SET('tests/testdata/texts.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE SINK default_responses(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('default_responses.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK retry_responses(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('retry_responses.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT id, HTTP_CALL(data, 'HTTP_SERVER/flaky-default?fail_first=2') AS response FROM texts WHERE id = 1 INTO default_responses;
SELECT id, HTTP_CALL(data, 'HTTP_SERVER/flaky-retry?fail_first=2', 30000, id - id + 2) AS response FROM texts INTO retry_responses;
