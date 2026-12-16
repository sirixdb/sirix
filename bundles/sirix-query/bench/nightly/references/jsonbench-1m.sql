-- The JSONBench 1M references of the nightly query legs (references/jsonbench-1m/qN.tsv), computed with
-- DuckDB 1.5.2 from the cleaned corpus whose SHA-256 nightly_queries.py pins. Run from this directory:
--   duckdb < jsonbench-1m.sql      (CORPUS below names the cleaned corpus)
-- The five queries are bench/jsonbench/queries.sql in DuckDB's dialect: hours and timestamps stay integer
-- arithmetic on time_us (UTC), Q4 writes the earliest microsecond and Q5 the span in whole milliseconds as
-- ClickHouse's date_diff counts them (millisecond boundaries crossed), so compare-results.py reads them as
-- it reads ClickHouse's answers.
SET VARIABLE corpus = 'bluesky-1m-clean.ndjson';
SET threads = 4;
CREATE TABLE bluesky AS
SELECT json ->> '$.did' AS did,
       CAST(json ->> '$.time_us' AS BIGINT) AS time_us,
       json ->> '$.kind' AS kind,
       json ->> '$.commit.collection' AS collection,
       json ->> '$.commit.operation' AS operation
FROM read_ndjson_objects(getvariable('corpus'));
COPY (SELECT coalesce(collection, '') AS event, count(*) AS c FROM bluesky GROUP BY event ORDER BY c DESC)
  TO 'jsonbench-1m/q1.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '');
COPY (SELECT coalesce(collection, '') AS event, count(*) AS c, count(DISTINCT did) AS users FROM bluesky
      WHERE kind = 'commit' AND operation = 'create' GROUP BY event ORDER BY c DESC)
  TO 'jsonbench-1m/q2.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '');
COPY (SELECT collection AS event, (time_us // 3600000000) % 24 AS hour_of_day, count(*) AS c FROM bluesky
      WHERE kind = 'commit' AND operation = 'create'
        AND collection IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')
      GROUP BY event, hour_of_day ORDER BY hour_of_day, event)
  TO 'jsonbench-1m/q3.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '');
COPY (SELECT did AS user_id, min(time_us) AS first_post_ts FROM bluesky
      WHERE kind = 'commit' AND operation = 'create' AND collection = 'app.bsky.feed.post'
      GROUP BY user_id ORDER BY first_post_ts ASC LIMIT 3)
  TO 'jsonbench-1m/q4.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '');
COPY (SELECT did AS user_id, max(time_us) // 1000 - min(time_us) // 1000 AS activity_span FROM bluesky
      WHERE kind = 'commit' AND operation = 'create' AND collection = 'app.bsky.feed.post'
      GROUP BY user_id ORDER BY activity_span DESC LIMIT 3)
  TO 'jsonbench-1m/q5.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '');
