-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Run with async.max_concurrency=1 so each query's second row reuses the first row's kept-alive connection:
-- 1. A dropped response on a reused connection is not replayed by default.
-- 2. An explicit retry count permits replay after a dropped response.
-- 3. A call that timed out on a kept-alive connection is not sent again by default.
CREATE LOGICAL SOURCE texts(id UINT64 NOT NULL, data VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR texts TYPE File SET('tests/testdata/texts.csv' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE SINK drop_default(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('drop_default.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK drop_retry(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('drop_retry.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
CREATE SINK slow_keepalive(id UINT64 NOT NULL, response VARSIZED NOT NULL) TYPE File SET('slow_keepalive.csv' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER."TYPE");
SELECT id, HTTP_CALL(data, 'HTTP_SERVER/drop-default?drop_on=2') AS response FROM texts INTO drop_default;
SELECT id, HTTP_CALL(ASYNC_DELAY(data, 0), 'HTTP_SERVER/drop-retry?drop_on=2', 30000, 1) AS response FROM texts INTO drop_retry;
SELECT id, HTTP_CALL(data, 'HTTP_SERVER/slow-keepalive?slow_after=1&delay_ms=3000', 500) AS response FROM texts INTO slow_keepalive;
