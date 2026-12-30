"""Refined event, trip lifecycle, demand-window and backfill models."""

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import connect, count


def _date_parameter(value):
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Expected an ISO date (YYYY-MM-DD), received {value!r}") from error


def refine_events(con, start="2000-01-01", end="2100-01-01"):
    """Idempotently upsert unique status events in an inclusive date range."""
    start_date, end_date = _date_parameter(start), _date_parameter(end)
    if end_date < start_date:
        raise ValueError("end date must be on or after start date")
    con.execute(
        """CREATE TABLE IF NOT EXISTS ref_trip_event(
            event_id VARCHAR PRIMARY KEY,
            trip_id VARCHAR,
            status VARCHAR,
            seq INTEGER,
            event_time TIMESTAMP,
            publish_time TIMESTAMP
        )"""
    )
    con.execute(
        """INSERT INTO ref_trip_event
           SELECT event_id,
                  upper(body->'payload'->>'trip_id'),
                  body->'payload'->>'status',
                  CAST(body->'payload'->>'source_sequence' AS INTEGER),
                  event_time,
                  publish_time
           FROM raw_trip
           WHERE CAST(event_time AS DATE) BETWEEN ? AND ?
           QUALIFY ROW_NUMBER() OVER (
               PARTITION BY event_id ORDER BY publish_time, event_id
           ) = 1
           ON CONFLICT (event_id) DO NOTHING""",
        [start_date, end_date],
    )


def lifecycle(con):
    """Rebuild trip state from event time, sequence and ID—not arrival order."""
    con.execute(
        """CREATE OR REPLACE TABLE ref_trip AS
           WITH event_state AS (
               SELECT trip_id,
                      arg_max(status, (event_time, seq, event_id)) AS final_status,
                      MIN(event_time) FILTER (WHERE status='BOOKED') AS booked_at,
                      MIN(event_time) FILTER (WHERE status='DRIVER_ASSIGNED') AS assigned_at,
                      MIN(event_time) FILTER (WHERE status='ARRIVED') AS arrived_at,
                      MIN(event_time) FILTER (WHERE status='STARTED') AS started_at,
                      MIN(event_time) FILTER (WHERE status='COMPLETED') AS completed_at,
                      MIN(event_time) FILTER (WHERE status='CANCELLED') AS cancelled_at
               FROM ref_trip_event
               GROUP BY trip_id
           )
           SELECT e.*,
                  t.driver_id,
                  t.vehicle_id,
                  t.pickup_zone,
                  t.drop_zone,
                  t.booking_channel,
                  CAST(t.fare_amount AS DECIMAL(10,2)) AS fare_amount,
                  CAST(e.booked_at AS DATE) AS trip_date,
                  date_diff('minute', e.booked_at, e.started_at) AS wait_min,
                  date_diff('minute', e.started_at, e.completed_at) AS duration_min,
                  CASE
                      WHEN e.cancelled_at IS NULL THEN NULL
                      WHEN e.arrived_at IS NOT NULL THEN 'AFTER_ARRIVAL'
                      WHEN e.assigned_at IS NOT NULL THEN 'AFTER_ASSIGNMENT'
                      ELSE 'BEFORE_ASSIGNMENT'
                  END AS cancel_stage,
                  CASE
                      WHEN e.completed_at IS NOT NULL
                           AND (e.started_at IS NULL OR e.completed_at < e.started_at)
                          THEN 'COMPLETED_WITHOUT_VALID_START'
                      WHEN e.completed_at IS NOT NULL AND e.cancelled_at IS NOT NULL
                          THEN 'COMPLETED_AND_CANCELLED'
                  END AS dq_flag
           FROM event_state e
           JOIN raw_trips t ON upper(t.trip_id) = e.trip_id"""
    )


def demand(con):
    """Aggregate bookings by pickup zone and five-minute event-time window."""
    con.execute(
        """CREATE OR REPLACE TABLE ref_demand_5min AS
           SELECT pickup_zone AS service_zone,
                  time_bucket(INTERVAL 5 MINUTE, booked_at) AS window_start,
                  COUNT(*) AS bookings
           FROM ref_trip
           WHERE booked_at IS NOT NULL
           GROUP BY service_zone, window_start"""
    )


def main():
    con = connect()
    try:
        refine_events(con)
        lifecycle(con)
        demand(con)
        for table in ("ref_trip_event", "ref_trip", "ref_demand_5min"):
            print(table, count(con, table))
        flagged = con.execute(
            "SELECT COUNT(*) FROM ref_trip WHERE dq_flag IS NOT NULL"
        ).fetchone()[0]
        print("flagged trips", flagged)
    finally:
        con.close()


if __name__ == "__main__":
    main()
