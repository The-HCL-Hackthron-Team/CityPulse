"""Generate deterministic synthetic CityPulse source data."""

import csv
import json
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import DATA

random.seed(9)
SOURCE = DATA / "source"
ZONES = ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL"]
BASE = datetime(2026, 12, 1)


def timestamp(value):
    return value.strftime("%Y-%m-%d %H:%M:%S")


def write_csv(name, rows):
    with (SOURCE / name).open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def write_jsonl(name, rows):
    with (SOURCE / name).open("w", encoding="utf-8") as output:
        for row in rows:
            output.write(row if isinstance(row, str) else json.dumps(row))
            output.write("\n")


def generate(trip_count=25_000):
    """Write all batch and streaming inputs; all records are synthetic."""
    SOURCE.mkdir(parents=True, exist_ok=True)
    vehicles = [
        {
            "vehicle_id": f"VEH{i:04d}",
            "vehicle_type": random.choice(["BIKE", "AUTO", "SEDAN", "SHUTTLE"]),
            "capacity": random.randint(1, 12),
            "service_zone": random.choice(ZONES),
            "active_flag": "Y",
        }
        for i in range(1, 501)
    ]
    drivers = [
        {
            "driver_id": f"DRV{i:04d}",
            "driver_type": random.choice(["FULL_TIME", "PART_TIME"]),
            "home_zone": random.choice(ZONES),
            "active_flag": "Y",
        }
        for i in range(1, 601)
    ]
    trips, status_events, payments, incidents, gps_events = [], [], [], [], []

    for i in range(1, trip_count + 1):
        trip_id = f"TRP{i:06d}"
        booking_time = BASE + timedelta(seconds=random.randint(0, 7 * 86400))
        vehicle_id = random.choice(vehicles)["vehicle_id"]
        driver_id = random.choice(drivers)["driver_id"]
        completed = random.random() < 0.88
        start_time = booking_time + timedelta(minutes=random.randint(3, 15))
        end_time = start_time + timedelta(minutes=random.randint(5, 45))
        fare = round(random.uniform(60, 600), 2)

        steps = [
            ("BOOKED", booking_time),
            ("DRIVER_ASSIGNED", booking_time + timedelta(minutes=1)),
            ("ARRIVED", start_time - timedelta(minutes=1)),
        ]
        if completed:
            steps.extend([("STARTED", start_time), ("COMPLETED", end_time)])
        else:
            steps = steps[: random.randint(1, 3)] + [("CANCELLED", start_time)]

        trips.append(
            {
                "trip_id": trip_id,
                "booking_id": f"BKG{i:06d}",
                "rider_id": f"RDR{random.randint(1, 8000):05d}",
                "driver_id": driver_id,
                "vehicle_id": vehicle_id,
                "pickup_zone": random.choice(ZONES),
                "drop_zone": random.choice(ZONES),
                "booking_time": timestamp(booking_time),
                "trip_start_time": timestamp(start_time) if completed else "",
                "trip_end_time": timestamp(end_time) if completed else "",
                "trip_status": "COMPLETED" if completed else "CANCELLED",
                "booking_channel": random.choice(["APP", "WEB", "CALL"]),
                "fare_amount": fare,
            }
        )

        for sequence, (status, event_time) in enumerate(steps, 1):
            delay = (
                random.randint(600, 1800)
                if random.random() < 0.01
                else random.randint(1, 30)
            )
            status_events.append(
                {
                    "event_id": f"{trip_id}-{sequence}",
                    "event_type": "TRIP_STATUS",
                    "event_time": timestamp(event_time),
                    "publish_time": timestamp(event_time + timedelta(seconds=delay)),
                    "schema_version": 1,
                    "payload": {
                        "trip_id": trip_id,
                        "status": status,
                        "source_sequence": sequence,
                    },
                }
            )

        for index in range(2):
            event_time = start_time + timedelta(minutes=index * 3)
            gps_events.append(
                {
                    "event_id": f"G{i:06d}-{index}",
                    "trip_id": trip_id,
                    "vehicle_id": vehicle_id,
                    "event_time": timestamp(event_time),
                    "latitude": round(random.uniform(12.85, 13.10), 5),
                    "longitude": round(random.uniform(77.45, 77.75), 5),
                    "speed_kmph": random.randint(0, 80),
                    "heading": random.randint(0, 359),
                    "device_id": f"DEV-{vehicle_id}",
                }
            )

        if completed and random.random() < 0.97:
            payment_ratio = random.random()
            amount = (
                fare
                if payment_ratio < 0.94
                else round(fare * (0.5 if payment_ratio < 0.98 else 1.2), 2)
            )
            payments.append(
                {
                    "payment_id": f"PAY{i:06d}",
                    "trip_id": trip_id,
                    "payment_time": timestamp(end_time + timedelta(minutes=2)),
                    "amount": amount,
                    "payment_status": "SUCCESS",
                    "payment_method": random.choice(["UPI", "CARD", "CASH"]),
                    "transaction_reference": f"TXN{i:08d}",
                }
            )

        if random.random() < 0.02:
            incident_time = start_time + timedelta(minutes=5)
            incidents.append(
                {
                    "incident_id": f"INC{i:06d}",
                    "trip_id": trip_id,
                    "incident_time": timestamp(incident_time),
                    "incident_type": random.choice(["DELAY", "BREAKDOWN", "ACCIDENT"]),
                    "severity": random.choice(["LOW", "MEDIUM", "HIGH"]),
                    "resolution_status": "RESOLVED",
                    "resolved_time": timestamp(
                        incident_time + timedelta(minutes=random.randint(5, 120))
                    ),
                }
            )

    gps_events += gps_events[:200]
    gps_events += [
        dict(gps_events[index], event_id=f"BAD{index}", latitude=999)
        for index in range(50)
    ]
    gps_events.append('{"event_id": "BROKEN", ')
    random.shuffle(status_events)
    for payment in payments:
        if payment["payment_method"] == "CARD":
            payment["trip_id"] = payment["trip_id"].lower()

    for name, rows in [
        ("trips.csv", trips),
        ("payments.csv", payments),
        ("vehicles.csv", vehicles),
        ("drivers.csv", drivers),
        ("service_incidents.csv", incidents),
    ]:
        write_csv(name, rows)
    write_jsonl("stream_events.json", status_events)
    write_jsonl("gps_events.json", gps_events)

    totals = {
        "trips": len(trips),
        "status_events": len(status_events),
        "gps_events": len(gps_events),
        "payments": len(payments),
    }
    print(
        "trips {trips} status events {status_events} gps {gps_events} "
        "payments {payments}".format(**totals)
    )
    return totals


if __name__ == "__main__":
    generate()
