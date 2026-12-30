"""Demonstrate an impossible lifecycle sequence and controlled backfill."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import connect
from warehouse import lifecycle, refine_events


def main():
    con = connect()
    try:
        con.execute(
            """DELETE FROM ref_trip_event
               WHERE status='STARTED'
                 AND trip_id=(
                     SELECT MIN(trip_id)
                     FROM ref_trip
                     WHERE final_status='COMPLETED'
                 )"""
        )
        lifecycle(con)
        print(
            con.execute(
                "SELECT trip_id, dq_flag FROM ref_trip WHERE dq_flag IS NOT NULL"
            ).fetchall()
        )
        refine_events(con, "2026-12-01", "2026-12-10")
        lifecycle(con)
        print(
            "flagged_after_backfill",
            con.execute(
                "SELECT COUNT(*) FROM ref_trip WHERE dq_flag IS NOT NULL"
            ).fetchone()[0],
        )
    finally:
        con.close()


if __name__ == "__main__":
    main()
