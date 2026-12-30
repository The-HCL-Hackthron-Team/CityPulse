import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "member1"))
sys.path.insert(0, str(ROOT / "member2"))

import ingest
import warehouse


class IngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.con = duckdb.connect(":memory:")
        ingest.setup(self.con)

    def tearDown(self):
        self.con.close()
        self.temp.cleanup()

    def test_contract_quarantines_invalid_message_and_keeps_valid_event(self):
        valid = {
            "event_id": "gps-1",
            "trip_id": "trip-1",
            "vehicle_id": "vehicle-1",
            "event_time": "2026-12-01 10:00:00",
            "latitude": 13.0,
            "longitude": 77.5,
            "speed_kmph": 20,
        }
        invalid = dict(valid, event_id="gps-bad", latitude=999)

        result = ingest.consume(
            self.con,
            "gps",
            [json.dumps(valid), json.dumps(invalid), '{"broken":'],
        )

        self.assertEqual(
            result,
            {
                "topic": "gps",
                "received": 3,
                "accepted": 1,
                "rejected": 2,
                "duplicate": 0,
            },
        )
        self.assertEqual(
            self.con.execute(
                "SELECT reason FROM quarantine ORDER BY reason"
            ).fetchall(),
            [("BAD_COORDINATE",), ("MALFORMED_JSON",)],
        )

    def test_replay_deduplicates_and_late_message_corrects_window(self):
        event = {
            "event_id": "gps-1",
            "trip_id": "trip-1",
            "vehicle_id": "vehicle-1",
            "event_time": "2026-12-01 10:00:00",
            "publish_time": "2026-12-01 10:11:00",
            "latitude": 13.0,
            "longitude": 77.5,
            "speed_kmph": 20,
        }
        line = json.dumps(event)

        first = ingest.consume(self.con, "gps", [line])
        second = ingest.consume(self.con, "gps", [line])
        ingest.windows(self.con)

        self.assertEqual(first["accepted"], 1)
        self.assertEqual(second["accepted"], 0)
        self.assertEqual(second["duplicate"], 1)
        self.assertEqual(
            self.con.execute(
                "SELECT on_time, late_corrections, final_count FROM gps_window"
            ).fetchone(),
            (0, 1, 1),
        )

    def test_contract_rejects_wrong_json_types(self):
        gps_event = {
            "event_id": "gps-typed",
            "trip_id": "trip-typed",
            "vehicle_id": "vehicle-typed",
            "event_time": "2026-12-01 10:00:00",
            "latitude": "13.0",
            "longitude": 77.5,
            "speed_kmph": 20,
        }
        trip_event = {
            "event_id": "trip-typed",
            "event_type": "TRIP_STATUS",
            "event_time": "2026-12-01 10:00:00",
            "publish_time": "2026-12-01 10:00:05",
            "schema_version": 1,
            "payload": {
                "trip_id": "TRP1",
                "status": ["COMPLETED"],
                "source_sequence": 1,
            },
        }

        self.assertEqual(ingest.check("gps", gps_event), "BAD_NUMERIC_VALUE")
        self.assertEqual(ingest.check("trip", trip_event), "BAD_EVENT_TYPE")


class WarehouseTests(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect(":memory:")
        ingest.setup(self.con)
        self.con.execute(
            """CREATE TABLE raw_trips(
                trip_id VARCHAR, driver_id VARCHAR, vehicle_id VARCHAR,
                pickup_zone VARCHAR, drop_zone VARCHAR, booking_channel VARCHAR,
                fare_amount VARCHAR
            )"""
        )
        self.con.execute(
            """INSERT INTO raw_trips VALUES
                ('TRP1', 'DRV1', 'VEH1', 'NORTH', 'SOUTH', 'APP', '100.00')"""
        )
        events = [
            ("event-1", "BOOKED", 1, "10:00:00", "10:00:05"),
            ("event-2", "STARTED", 2, "10:05:00", "10:05:05"),
            ("event-3", "COMPLETED", 3, "10:20:00", "10:20:05"),
        ]
        for event_id, status, sequence, event_time, publish_time in events:
            body = {
                "event_type": "TRIP_STATUS",
                "payload": {
                    "trip_id": "TRP1",
                    "status": status,
                    "source_sequence": sequence,
                },
            }
            self.con.execute(
                """INSERT INTO raw_trip
                   VALUES (?, CAST(? AS JSON), ?, ?, now())""",
                [
                    event_id,
                    json.dumps(body),
                    f"2026-12-01 {event_time}",
                    f"2026-12-01 {publish_time}",
                ],
            )

    def tearDown(self):
        self.con.close()

    def test_refine_is_idempotent_and_lifecycle_uses_event_time(self):
        warehouse.refine_events(self.con, "2026-12-01", "2026-12-01")
        warehouse.refine_events(self.con, "2026-12-01", "2026-12-01")
        warehouse.lifecycle(self.con)

        self.assertEqual(
            self.con.execute(
                "SELECT COUNT(*) FROM ref_trip_event"
            ).fetchone()[0],
            3,
        )
        self.assertEqual(
            self.con.execute(
                "SELECT final_status, wait_min, duration_min, dq_flag FROM ref_trip"
            ).fetchone(),
            ("COMPLETED", 5, 15, None),
        )

    def test_backfill_rejects_invalid_date_range(self):
        with self.assertRaises(ValueError):
            warehouse.refine_events(self.con, "2026-12-02", "2026-12-01")


if __name__ == "__main__":
    unittest.main()
