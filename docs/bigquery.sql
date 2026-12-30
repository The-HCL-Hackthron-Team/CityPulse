-- Design only: BigQuery deployment SQL; not executed by the local pipeline.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS refined;

CREATE TABLE IF NOT EXISTS raw.trip_event (
  event_id STRING,
  trip_id STRING,
  status STRING,
  source_sequence INT64,
  event_time TIMESTAMP,
  publish_time TIMESTAMP,
  ingested_at TIMESTAMP
)
PARTITION BY DATE(event_time)
CLUSTER BY trip_id;

CREATE TABLE IF NOT EXISTS refined.trip_event
PARTITION BY DATE(event_time)
CLUSTER BY trip_id
AS SELECT * FROM raw.trip_event WHERE FALSE;

DECLARE start_date DATE DEFAULT DATE '2026-12-01';
DECLARE end_date DATE DEFAULT DATE '2026-12-10';

MERGE refined.trip_event AS target
USING (
  SELECT * EXCEPT(row_num)
  FROM (
    SELECT *,
      ROW_NUMBER() OVER (
        PARTITION BY event_id
        ORDER BY publish_time, event_id
      ) AS row_num
    FROM raw.trip_event
    WHERE DATE(event_time) BETWEEN start_date AND end_date
  )
  WHERE row_num = 1
) AS source
ON target.event_id = source.event_id
WHEN NOT MATCHED THEN
  INSERT (event_id, trip_id, status, source_sequence, event_time, publish_time, ingested_at)
  VALUES (source.event_id, source.trip_id, source.status, source.source_sequence,
          source.event_time, source.publish_time, source.ingested_at);

-- Partition filters reduce scanned bytes. Clustering helps trip_id filters on
-- sufficiently large tables; it may not help small tables or other predicates.
