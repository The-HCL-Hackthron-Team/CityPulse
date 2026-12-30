"""Local simulation of batch landing and Pub/Sub-style event consumption."""

import json
import re
import shutil
import sys
import tempfile
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import DATA, connect, count, sha256

SOURCE = DATA / "source"
LAKE = DATA / "lake"
BATCH_FILES = [
    "trips.csv",
    "payments.csv",
    "vehicles.csv",
    "drivers.csv",
    "service_incidents.csv",
]
STREAM_FILES = ("stream_events.json", "gps_events.json")
TABLES = {
    "trips.csv": "raw_trips",
    "payments.csv": "raw_payments",
    "vehicles.csv": "raw_vehicles",
    "drivers.csv": "raw_drivers",
    "service_incidents.csv": "raw_service_incidents",
}
STATUSES = {
    "BOOKED",
    "DRIVER_ASSIGNED",
    "ARRIVED",
    "STARTED",
    "COMPLETED",
    "CANCELLED",
}
IDENTIFIER = re.compile(r"^[A-Za-z0-9_-]+$")


def setup(con):
    con.execute(
        """CREATE TABLE IF NOT EXISTS manifest(
            object VARCHAR,
            checksum VARCHAR,
            batch_id VARCHAR,
            ingested_at TIMESTAMPTZ,
            state VARCHAR,
            PRIMARY KEY (object, batch_id)
        )"""
    )
    for topic in ("gps", "trip"):
        con.execute(
            f"""CREATE TABLE IF NOT EXISTS raw_{topic}(
                event_id VARCHAR PRIMARY KEY,
                body JSON,
                event_time TIMESTAMP,
                publish_time TIMESTAMP,
                processing_time TIMESTAMPTZ
            )"""
        )
    con.execute(
        """CREATE TABLE IF NOT EXISTS quarantine(
            topic VARCHAR,
            reason VARCHAR,
            body VARCHAR,
            rejected_at TIMESTAMPTZ,
            UNIQUE(topic, body)
        )"""
    )
    con.execute(
        """CREATE TABLE IF NOT EXISTS run_audit(
            topic VARCHAR,
            received BIGINT,
            accepted BIGINT,
            rejected BIGINT,
            duplicate BIGINT,
            run_at TIMESTAMPTZ
        )"""
    )


def _quoted(path):
    return "'" + str(path).replace("'", "''") + "'"


def land(con, name, batch_id):
    """Copy an immutable source object to a partitioned raw landing path."""
    source = SOURCE / name
    if not source.is_file():
        raise FileNotFoundError(f"Missing generated source file: {source}")

    digest = sha256(source)
    prior = con.execute(
        """SELECT object, checksum, state FROM manifest
           WHERE checksum=? AND state='LOADED' AND object LIKE ? LIMIT 1""",
        [digest, f"%source={Path(name).stem}%"],
    ).fetchone()
    if prior:
        return None

    date_partition = datetime.now().strftime("%Y-%m-%d")
    target = (
        LAKE
        / "raw"
        / f"source={Path(name).stem}"
        / f"ingestion_date={date_partition}"
        / f"batch_id={batch_id}"
        / name
    )
    existing = con.execute(
        "SELECT checksum, state FROM manifest WHERE object=? AND batch_id=?",
        [str(target), batch_id],
    ).fetchone()
    if existing:
        if existing[0] != digest:
            raise RuntimeError(f"Source changed while retrying landing: {source}")
        if not target.is_file() or sha256(target) != digest:
            raise RuntimeError(f"Landed object is missing or has changed: {target}")
        return target

    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    con.execute(
        "INSERT INTO manifest VALUES (?, ?, ?, now(), 'LANDED')",
        [str(target), digest, batch_id],
    )
    return target


def mark_loaded(con, target):
    con.execute(
        "UPDATE manifest SET state='LOADED' WHERE object=?",
        [str(target)],
    )


def _valid_timestamp(value):
    try:
        datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        return False
    return True


def check(topic, event):
    """Return a stable rejection reason, or None when an event meets contract."""
    required = {
        "gps": (
            "event_id",
            "trip_id",
            "vehicle_id",
            "event_time",
            "latitude",
            "longitude",
            "speed_kmph",
        ),
        "trip": (
            "event_id",
            "event_type",
            "event_time",
            "publish_time",
            "schema_version",
            "payload",
        ),
    }
    if topic not in required:
        raise ValueError(f"Unsupported topic: {topic}")
    if not isinstance(event, dict):
        return "INVALID_EVENT"
    if any(event.get(field) in (None, "") for field in required[topic]):
        return "MISSING_FIELD"

    for field in ("event_id", "trip_id"):
        value = event.get(field)
        if value is not None and (
            not isinstance(value, str) or not IDENTIFIER.fullmatch(value)
        ):
            return "BAD_IDENTIFIER"
    if topic == "gps":
        if not isinstance(event.get("vehicle_id"), str) or not IDENTIFIER.fullmatch(
            event["vehicle_id"]
        ):
            return "BAD_IDENTIFIER"
        if not _valid_timestamp(event["event_time"]):
            return "BAD_TIMESTAMP"
        numeric_values = (
            event["latitude"],
            event["longitude"],
            event["speed_kmph"],
        )
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            for value in numeric_values
        ):
            return "BAD_NUMERIC_VALUE"
        latitude, longitude, speed = numeric_values
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            return "BAD_COORDINATE"
        if not 0 <= speed <= 200:
            return "BAD_SPEED"
    else:
        if not _valid_timestamp(event["event_time"]) or not _valid_timestamp(
            event["publish_time"]
        ):
            return "BAD_TIMESTAMP"
        if type(event["schema_version"]) is not int or event["schema_version"] != 1:
            return "BAD_SCHEMA_VERSION"
        payload = event.get("payload")
        if not isinstance(payload, dict):
            return "BAD_PAYLOAD"
        payload_trip_id = payload.get("trip_id")
        if not isinstance(payload_trip_id, str) or not IDENTIFIER.fullmatch(
            payload_trip_id
        ):
            return "BAD_IDENTIFIER"
        if (
            event["event_type"] != "TRIP_STATUS"
            or not isinstance(payload.get("status"), str)
            or payload["status"] not in STATUSES
        ):
            return "BAD_EVENT_TYPE"
        sequence = payload.get("source_sequence")
        if type(sequence) is not int or sequence < 1:
            return "BAD_SEQUENCE"
    return None


def consume(con, topic, lines):
    """Validate, persist and deduplicate events; quarantine poison messages."""
    valid_lines, rejected = [], []
    received = 0
    for line in lines:
        received += 1
        try:
            event = json.loads(line)
            reason = check(topic, event)
        except (json.JSONDecodeError, TypeError):
            event, reason = None, "MALFORMED_JSON"
        if reason:
            rejected.append((topic, reason, line.strip()))
        else:
            valid_lines.append(line.strip())

    table = f"raw_{topic}"
    before = count(con, table)
    if valid_lines:
        DATA.mkdir(parents=True, exist_ok=True)
        staged_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                dir=DATA,
                prefix=f"_{topic}_",
                suffix=".jsonl",
                delete=False,
            ) as staged:
                staged_path = Path(staged.name)
                staged.write("\n".join(valid_lines) + "\n")
            con.execute(
                f"""INSERT INTO {table}
                    SELECT event->>'event_id',
                           event,
                           CAST(event->>'event_time' AS TIMESTAMP),
                           COALESCE(
                               TRY_CAST(event->>'publish_time' AS TIMESTAMP),
                               CAST(event->>'event_time' AS TIMESTAMP)
                           ),
                           now()
                    FROM read_json_objects(?) AS messages(event)
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY event->>'event_id'
                        ORDER BY event->>'publish_time', event->>'event_id'
                    ) = 1
                    ON CONFLICT (event_id) DO NOTHING""",
                [str(staged_path)],
            )
        finally:
            if staged_path is not None:
                staged_path.unlink(missing_ok=True)

    for rejected_topic, reason, body in rejected:
        con.execute(
            """INSERT INTO quarantine VALUES (?, ?, ?, now())
               ON CONFLICT (topic, body) DO NOTHING""",
            [rejected_topic, reason, body],
        )
    accepted = count(con, table) - before
    stats = {
        "topic": topic,
        "received": received,
        "accepted": accepted,
        "rejected": len(rejected),
        "duplicate": len(valid_lines) - accepted,
    }
    con.execute(
        "INSERT INTO run_audit VALUES (?, ?, ?, ?, ?, now())",
        list(stats.values()),
    )
    print(stats)
    return stats


def windows(con, lateness_minutes=5):
    """Rebuild five-minute GPS activity windows with late counts separated."""
    if type(lateness_minutes) is not int or lateness_minutes < 0:
        raise ValueError("lateness_minutes must be a non-negative integer")
    con.execute(
        f"""CREATE OR REPLACE TABLE gps_events_timed AS
            SELECT event_id,
                   event_time,
                   time_bucket(INTERVAL 5 MINUTE, event_time) AS window_start,
                   COALESCE(publish_time, event_time) AS arrived,
                   COALESCE(publish_time, event_time) >
                       time_bucket(INTERVAL 5 MINUTE, event_time)
                           + INTERVAL {5 + lateness_minutes} MINUTE AS is_late
            FROM raw_gps"""
    )
    con.execute(
        """CREATE OR REPLACE TABLE gps_window AS
           SELECT window_start,
                  COUNT(*) FILTER (WHERE NOT is_late) AS on_time,
                  COUNT(*) FILTER (WHERE is_late) AS late_corrections,
                  COUNT(*) AS final_count
           FROM gps_events_timed
           GROUP BY window_start"""
    )


def ingest_batch(con, batch_id="B001"):
    for name in BATCH_FILES:
        target = land(con, name, batch_id)
        if target is None:
            print(name, "already loaded, skipped")
            continue
        table = TABLES[name]
        con.execute(
            f"""CREATE OR REPLACE TABLE {table} AS
                SELECT *, ? AS batch_id, now() AS ingested_at
                FROM read_csv({_quoted(target)}, header=true, all_varchar=true)""",
            [batch_id],
        )
        mark_loaded(con, target)
        print(table, count(con, table))


def main():
    con = connect()
    try:
        setup(con)
        ingest_batch(con)
        stream_targets = {
            name: land(con, name, "B001") for name in STREAM_FILES
        }
        trip_stats = consume(
            con,
            "trip",
            (SOURCE / "stream_events.json").read_text(encoding="utf-8").splitlines(),
        )
        gps_stats = consume(
            con,
            "gps",
            (SOURCE / "gps_events.json").read_text(encoding="utf-8").splitlines(),
        )
        for name, stats in zip(STREAM_FILES, (trip_stats, gps_stats)):
            if stream_targets[name]:
                mark_loaded(con, stream_targets[name])
        windows(con)
    finally:
        con.close()


if __name__ == "__main__":
    main()
