# Member 1: data contracts and landing

The local pipeline is a reproducible DuckDB simulation. Input records are
synthetic; no passenger, driver, or live GPS data is used.

## Event contracts

| Topic | Required fields | Types and accepted values |
|---|---|---|
| GPS | `event_id`, `trip_id`, `vehicle_id`, `event_time`, `latitude`, `longitude`, `speed_kmph` | IDs are non-empty alphanumeric strings with `_` and `-` allowed; timestamp is `YYYY-MM-DD HH:MM:SS`; latitude -90..90; longitude -180..180; speed 0..200 km/h |
| Trip status | `event_id`, `event_type`, `event_time`, `publish_time`, `schema_version`, `payload` | `event_type=TRIP_STATUS`; schema version 1; payload has a valid `trip_id`, positive integer `source_sequence`, and status BOOKED, DRIVER_ASSIGNED, ARRIVED, STARTED, COMPLETED, or CANCELLED |

`event_time` is when an event happened, `publish_time` is when the producer
sent it, and `processing_time` is assigned by the local consumer when it
stores it. GPS sources without a publish timestamp use event time for the
publish-time column and retain their original JSON unchanged in `body`.

Invalid JSON and invalid events are written to `quarantine` with a reason code;
they do not prevent valid events in the same input from being stored. The
supported reasons include `MALFORMED_JSON`, `MISSING_FIELD`, `BAD_TIMESTAMP`,
`BAD_IDENTIFIER`, `BAD_NUMERIC_VALUE`, `BAD_COORDINATE`, `BAD_SPEED`,
`BAD_SCHEMA_VERSION`, `BAD_PAYLOAD`, `BAD_EVENT_TYPE`, and `BAD_SEQUENCE`.

## Landing and replay

Batch objects are copied unchanged under
`data/lake/raw/source=<source>/ingestion_date=<date>/batch_id=<batch>/`.
The manifest records the landed path, SHA-256 checksum, batch, ingestion
timestamp, and state. A retry of a partially completed landing verifies the
checksum before loading; already-loaded source files are skipped. Event IDs
are unique keys in the raw event tables, so replaying the same stream does not
repeat business effects. Quarantine rows are unique per topic and message.

## Window and recovery policy

GPS activity uses five-minute event-time windows. The warehouse classifies an
event as late when its publish timestamp is more than five minutes after the
end of its event-time window; late records remain in raw storage and the
aggregate is rebuilt from the complete event set so late data can correct the
window. Trip status events are rebuilt by event time, source sequence, then
event ID, not arrival order. `member2/warehouse.py` accepts an inclusive date
range for controlled reprocessing.

The local consumer stores a message before it is considered acknowledged. A
production Pub/Sub consumer must acknowledge only after durable storage,
allow redelivery on transient failures, and configure a dead-letter topic
after a bounded retry count. Invalid messages are quarantined/dead-lettered
while valid messages continue.

## Retention proposal (GCP design only)

Retain raw objects for 90 days, then transition to Cloud Storage Coldline.
Enable object versioning for recovery and keep quarantined payloads for 30
days. These lifecycle policies are proposals and are not deployed by the
local simulation.
