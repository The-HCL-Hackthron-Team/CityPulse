
"""Member 3: Six CityPulse failure recovery drills."""

import pathlib
import sys
import json

ROOT = pathlib.Path(__file__).resolve().parents[1]

sys.path[:0] = [
    str(ROOT),
    str(ROOT / "member1"),
    str(ROOT / "member2"),
    str(ROOT / "member3")
]

from common import connect, DATA
import ingest
import warehouse
import publish

con = connect()


def query(sql):
    return con.execute(sql).fetchall()


def totals():
    return query(
        "SELECT SUM(trips), SUM(net_revenue) FROM mart_revenue"
    )


def rebuild():
    warehouse.refine_events(con)
    warehouse.lifecycle(con)
    warehouse.demand(con)
    publish.reconcile(con)


def result(number, name, passed):
    print(
        f"DRILL {number} {name}: "
        f"{'PASS' if passed else 'FAIL'}"
    )
    assert passed, f"Drill {number} failed"


try:
    # DRILL 1: Duplicate message replay x3
    before = totals()

    lines = (
        DATA / "source" / "stream_events.json"
    ).read_text(encoding="utf-8").splitlines()

    for _ in range(3):
        ingest.consume(con, "trip", lines)

    rebuild()
    publish.publish(con)

    result(1, "duplicate replay x3", totals() == before)

    # DRILL 2: Older status arrives last
    trip = query("""
        SELECT trip_id
        FROM ref_trip
        WHERE final_status = 'COMPLETED'
        ORDER BY trip_id
        LIMIT 1
    """)[0][0]

    old = {
        "event_id": f"{trip}-OLD",
        "event_type": "TRIP_STATUS",
        "event_time": "2026-11-01 00:00:00",
        "publish_time": "2026-12-09 00:00:00",
        "schema_version": 1,
        "payload": {
            "trip_id": trip,
            "status": "DRIVER_ASSIGNED",
            "source_sequence": 0
        }
    }

    ingest.consume(con, "trip", [json.dumps(old)])
    rebuild()

    final_state = query(
        f"SELECT final_status FROM ref_trip WHERE trip_id='{trip}'"
    )[0][0]

    result(2, "older status arrives last", final_state == "COMPLETED")

    # DRILL 3: Late GPS event
    late = {
        "event_id": "LATE-1",
        "trip_id": trip,
        "vehicle_id": "VEH0001",
        "event_time": "2026-12-02 10:00:00",
        "publish_time": "2026-12-02 11:00:00",
        "latitude": 12.9,
        "longitude": 77.6,
        "speed_kmph": 20
    }

    ingest.consume(con, "gps", [json.dumps(late)])
    ingest.windows(con)

    late_status = query("""
        SELECT is_late
        FROM gps_events_timed
        WHERE event_id = 'LATE-1'
    """)[0][0]

    result(3, "late GPS corrected window", late_status is True)

    # DRILL 4: Poison message
    late["event_id"] = "OK-1"

    bad_lat = dict(late, event_id="BADLAT", latitude=500)

    stats = ingest.consume(
        con,
        "gps",
        [
            "{not json",
            json.dumps(bad_lat),
            json.dumps(late)
        ]
    )

    result(
        4,
        "poison message",
        stats["accepted"] + stats["duplicate"] == 1
        and stats["rejected"] == 2
    )

    # DRILL 5: Partial warehouse load and rollback
    publish.publish(con)

    snapshot = (
        totals(),
        query("SELECT SUM(bookings) FROM mart_zone_ops")
    )

    con.execute("UPDATE recon SET paid = paid + 1")

    try:
        publish.publish(con, fail_midway=True)
    except RuntimeError as error:
        print("Caught expected failure:", error)

    unchanged = (
        totals(),
        query("SELECT SUM(bookings) FROM mart_zone_ops")
    ) == snapshot

    publish.reconcile(con)
    publish.publish(con)

    result(
        5,
        "partial load rollback and rerun",
        unchanged and totals() == snapshot[0]
    )

    # DRILL 6: Orphan payment
    con.execute("""
        INSERT INTO raw_payments
        SELECT * REPLACE (
            'PAYX' AS payment_id,
            'TRP999999' AS trip_id,
            'TXNX' AS transaction_reference
        )
        FROM raw_payments
        LIMIT 1
    """)

    publish.reconcile(con)
    blocked = not publish.gate(con)

    con.execute("""
        DELETE FROM raw_payments
        WHERE payment_id = 'PAYX'
    """)

    publish.reconcile(con)

    result(
        6,
        "orphan payment blocks publish",
        blocked and publish.gate(con)
    )

finally:
    con.close()
