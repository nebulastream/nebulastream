-- Native scalars, nullable VARSIZED values, and distinct typed constant identities cross the coroutine boundary.
CREATE LOGICAL SOURCE typed_nullable(id UINT64 NOT NULL, letter CHAR NOT NULL, score FLOAT64 NOT NULL, text VARSIZED);
CREATE PHYSICAL SOURCE FOR typed_nullable TYPE File SET('tests/testdata/typed_nullable.csv' AS "SOURCE".FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE LOGICAL SOURCE textstream(id UINT64 NOT NULL, data VARSIZED NOT NULL);
CREATE PHYSICAL SOURCE FOR textstream TYPE File SET('tests/testdata/texts.csv' AS "SOURCE".FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
CREATE SINK nullable_results(id UINT64 NOT NULL, letter CHAR NOT NULL, score FLOAT64 NOT NULL, text VARSIZED, missing BOOLEAN NOT NULL) TYPE File SET('typed_nullable.csv' AS "SINK".FILE_PATH, 'CSV' AS "SINK".OUTPUT_FORMAT);
CREATE SINK identity_results(id UINT64 NOT NULL, number UINT8 NOT NULL, text VARSIZED NOT NULL, literal VARSIZED NOT NULL) TYPE File SET('typed_identity.csv' AS "SINK".FILE_PATH, 'CSV' AS "SINK".OUTPUT_FORMAT);
SELECT id,
       ASYNC_DELAY(letter, 0) AS letter,
       ASYNC_DELAY(score, 0) AS score,
       ASYNC_DELAY(text, 0) AS text,
       ASYNC_DELAY(text, 0) IS NULL AS missing
FROM typed_nullable INTO nullable_results;
-- Equal-looking constants of different types are distinct calls, and a string literal is not a field reference.
SELECT id, ASYNC_DELAY(1, 0) AS number, ASYNC_DELAY('1', 0) AS text, ASYNC_DELAY('DATA', 0) AS literal
FROM textstream WHERE ASYNC_DELAY(data, 0) = 'Hello' INTO identity_results;
