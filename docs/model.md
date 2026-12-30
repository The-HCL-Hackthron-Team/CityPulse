# Member 2: refined model

| Table | Grain | Business key | BigQuery partition | Suggested cluster |
|---|---|---|---|---|
| `ref_trip_event` | One accepted trip-status event | `event_id` | Event date | `trip_id` |
| `ref_trip` | One trip reconstructed from status events | `trip_id` | `trip_date` | `pickup_zone`, `vehicle_id` |
| `ref_demand_5min` | One pickup zone and five-minute booking window | `service_zone`, `window_start` | Window date | `service_zone` |

The local equivalents are DuckDB tables in `data/citypulse.duckdb`; partitioning
and clustering are documented for a future BigQuery deployment only.

`ref_trip_event` is idempotently populated from raw trip events by event ID.
`ref_trip` is rebuilt from the full refined event set and selects the latest
state by `(event_time, source_sequence, event_id)`, so a late-arriving stale
event cannot overwrite a newer state. Wait time is `started_at - booked_at`;
trip duration is `completed_at - started_at`. Cancellation stage and
impossible sequences are exposed as `cancel_stage` and `dq_flag`.

`ref_demand_5min` counts bookings by pickup zone and five-minute event-time
window. Backfills pass an inclusive start and end date to
`refine_events(con, start, end)` and then rebuild lifecycle and demand models.
