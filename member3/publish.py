
"""Member 3: Payment reconciliation, quality gate, marts and analytics."""

import sys
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common import connect, DATA


def reconcile(con):
    # Step 1: Standardise payment identifiers and detect duplicates.
    con.execute("""
        CREATE OR REPLACE TABLE ref_payment AS
        SELECT
            payment_id,
            UPPER(TRIM(trip_id)) AS trip_id,
            CAST(amount AS DECIMAL(10,2)) AS amount,
            payment_status,
            transaction_reference,
            ROW_NUMBER() OVER (
                PARTITION BY transaction_reference
                ORDER BY payment_time, payment_id
            ) > 1 AS is_duplicate
        FROM raw_payments
    """)

    # Step 2: Match successful payments against completed trips.
    con.execute("""
        CREATE OR REPLACE TABLE recon AS
        WITH payments AS (
            SELECT
                trip_id,
                SUM(amount) AS paid
            FROM ref_payment
            WHERE UPPER(payment_status) = 'SUCCESS'
              AND NOT is_duplicate
            GROUP BY trip_id
        )
        SELECT
            t.trip_id,
            t.trip_date,
            t.pickup_zone,
            t.fare_amount,
            COALESCE(p.paid, 0) AS paid,
            CASE
                WHEN p.paid IS NULL THEN 'UNPAID'
                WHEN p.paid < t.fare_amount THEN 'PARTIAL'
                WHEN p.paid > t.fare_amount THEN 'OVERPAID'
                ELSE 'PAID'
            END AS pay_state
        FROM ref_trip t
        LEFT JOIN payments p ON t.trip_id = p.trip_id
        WHERE t.final_status = 'COMPLETED'
    """)


def gate(con):
    """Block trusted marts when critical quality checks fail."""

    checks = {
        "orphan_payments": """
            SELECT COUNT(*)
            FROM ref_payment
            WHERE trip_id NOT IN (SELECT trip_id FROM ref_trip)
        """,
        "duplicate_payments": """
            SELECT COUNT(*)
            FROM ref_payment
            WHERE is_duplicate
        """,
        "trip_count_gap": """
            SELECT COUNT(*) FROM raw_trips
        """,
        "duplicate_trips": """
            SELECT COUNT(*) - COUNT(DISTINCT trip_id)
            FROM ref_trip
        """
    }

    results = {}

    for name, query in checks.items():
        results[name] = con.execute(query).fetchone()[0]

    # Compare source and refined trip counts.
    raw_count = results["trip_count_gap"]
    refined_count = con.execute(
        "SELECT COUNT(*) FROM ref_trip"
    ).fetchone()[0]

    results["trip_count_gap"] = raw_count - refined_count

    failed = {
        name: count
        for name, count in results.items()
        if count != 0
    }

    con.execute("""
        CREATE TABLE IF NOT EXISTS gate_log (
            run_at TIMESTAMPTZ,
            status VARCHAR,
            detail VARCHAR
        )
    """)

    status = "BLOCKED" if failed else "PASSED"

    con.execute(
        "INSERT INTO gate_log VALUES (now(), ?, ?)",
        [status, str(results)]
    )

    print("GATE", status, results)

    return not failed


def publish(con, fail_midway=False):
    """Publish both marts atomically."""

    con.execute("BEGIN TRANSACTION")

    try:
        con.execute("""
            CREATE OR REPLACE TABLE mart_revenue AS
            SELECT
                trip_date,
                pickup_zone AS service_zone,
                COUNT(*) AS trips,
                SUM(fare_amount) AS billed,
                SUM(paid) AS net_revenue,
                COUNT(*) FILTER (
                    WHERE pay_state <> 'PAID'
                ) AS mismatched
            FROM recon
            GROUP BY trip_date, pickup_zone
        """)

        if fail_midway:
            raise RuntimeError("Injected failure before second mart")

        con.execute("""
            CREATE OR REPLACE TABLE mart_zone_ops AS
            SELECT
                trip_date,
                pickup_zone AS service_zone,
                COUNT(*) AS bookings,
                ROUND(AVG(wait_min), 2) AS avg_wait_min,
                ROUND(AVG(duration_min), 2) AS avg_duration_min,
                COUNT(*) FILTER (
                    WHERE final_status = 'CANCELLED'
                ) AS cancelled
            FROM ref_trip
            GROUP BY trip_date, pickup_zone
        """)

        con.execute("COMMIT")

    except Exception:
        con.execute("ROLLBACK")
        raise


# Ten analytical queries.
QUERIES = {

    "q01_demand_5min": """
        SELECT *
        FROM ref_demand_5min
        ORDER BY bookings DESC, window_start
        LIMIT 20
    """,

    "q02_wait_duration": """
        SELECT
            pickup_zone,
            ROUND(AVG(wait_min), 2) AS wait_min,
            ROUND(AVG(duration_min), 2) AS duration_min
        FROM ref_trip
        GROUP BY pickup_zone
        ORDER BY pickup_zone
    """,

    "q03_utilisation": """
        SELECT
            v.vehicle_type,
            v.service_zone,
            COUNT(DISTINCT v.vehicle_id) AS vehicles,
            ROUND(
                100.0 * COALESCE(SUM(t.duration_min), 0)
                / (COUNT(DISTINCT v.vehicle_id) * 7 * 24 * 60),
                2
            ) AS utilisation_pct
        FROM raw_vehicles v
        LEFT JOIN ref_trip t
            ON t.vehicle_id = v.vehicle_id
        GROUP BY v.vehicle_type, v.service_zone
        ORDER BY v.vehicle_type, v.service_zone
    """,

    "q04_cancellation": """
        SELECT
            booking_channel,
            pickup_zone,
            cancel_stage,
            COUNT(*) AS cancelled,
            ROUND(
                100.0 * COUNT(*) /
                (
                    SELECT COUNT(*)
                    FROM ref_trip x
                    WHERE x.booking_channel = r.booking_channel
                      AND x.pickup_zone = r.pickup_zone
                ),
                2
            ) AS cancel_rate_pct
        FROM ref_trip r
        WHERE cancel_stage IS NOT NULL
        GROUP BY booking_channel, pickup_zone, cancel_stage
        ORDER BY booking_channel, pickup_zone, cancel_stage
    """,

    "q05_driver_shift": """
        SELECT
            LEFT(SHA256(driver_id), 12) AS driver_key,
            trip_date,
            CASE
                WHEN HOUR(completed_at) < 8 THEN 'NIGHT'
                WHEN HOUR(completed_at) < 16 THEN 'DAY'
                ELSE 'EVENING'
            END AS shift,
            COUNT(*) AS completed
        FROM ref_trip
        WHERE final_status = 'COMPLETED'
        GROUP BY driver_key, trip_date, shift
        ORDER BY completed DESC
        LIMIT 20
    """,

    "q06_revenue": """
        SELECT *
        FROM mart_revenue
        ORDER BY trip_date, service_zone
    """,

    "q07_late_events": """
        SELECT
            CASE
                WHEN delay_seconds <= 30 THEN '0-30s'
                WHEN delay_seconds <= 300 THEN '31s-5m'
                ELSE 'over 5m'
            END AS delay,
            COUNT(*) AS events
        FROM (
            SELECT DATE_DIFF(
                'second', event_time, publish_time
            ) AS delay_seconds
            FROM raw_trip
        )
        GROUP BY delay
        ORDER BY delay
    """,

    "q08_incidents": """
        SELECT
            t.pickup_zone,
            i.severity,
            COUNT(*) AS incidents,
            ROUND(
                AVG(
                    DATE_DIFF(
                        'minute',
                        CAST(i.incident_time AS TIMESTAMP),
                        CAST(i.resolved_time AS TIMESTAMP)
                    )
                ),
                1
            ) AS avg_resolve_min
        FROM raw_service_incidents i
        JOIN ref_trip t ON t.trip_id = i.trip_id
        GROUP BY t.pickup_zone, i.severity
        ORDER BY t.pickup_zone, i.severity
    """,

    "q09_imbalance": """
        WITH demand AS (
            SELECT
                pickup_zone AS zone,
                COUNT(*) AS demand
            FROM ref_trip
            GROUP BY pickup_zone
        ),
        supply AS (
            SELECT
                service_zone AS zone,
                COUNT(*) AS supply
            FROM raw_vehicles
            WHERE active_flag = 'Y'
            GROUP BY service_zone
        )
        SELECT
            zone,
            demand,
            supply,
            ROUND(demand * 1.0 / supply, 1) AS demand_per_vehicle
        FROM demand
        JOIN supply USING (zone)
        ORDER BY demand_per_vehicle DESC
    """,

    "q10_scorecard": """
        SELECT
            topic,
            SUM(received) AS received,
            SUM(accepted) AS accepted,
            SUM(rejected) AS rejected,
            SUM(duplicate) AS duplicate,
            MAX(run_at) AS last_run
        FROM run_audit
        GROUP BY topic
    """
}


def analytics(con):
    """Export all ten analytical reports."""

    output = DATA / "outputs"
    output.mkdir(parents=True, exist_ok=True)

    for name, query in QUERIES.items():
        filepath = (output / f"{name}.csv").as_posix()

        con.execute(
            f"COPY ({query}) TO '{filepath}' (HEADER, DELIMITER ',')"
        )

        print("Created:", name + ".csv")

    print("\n10 outputs written to:", output)

    print("\nPayment reconciliation:")
    print(
        con.execute("""
            SELECT pay_state, COUNT(*)
            FROM recon
            GROUP BY pay_state
            ORDER BY pay_state
        """).fetchall()
    )


def main():
    con = connect()

    try:
        reconcile(con)

        if not gate(con):
            sys.exit("Trusted marts NOT published")

        publish(con)
        analytics(con)

    finally:
        con.close()


if __name__ == "__main__":
    main()
