# CityPulse: Member 1 and Member 2

This repository implements the first two member guides for the real-time
mobility assignment:

- **Member 1:** deterministic synthetic data, checksum-tracked raw landing,
  event contracts, quarantine, and replay-safe local streaming simulation.
- **Member 2:** idempotent event refinement, deterministic trip lifecycle,
  five-minute demand windows, and controlled date-range backfill.

The runnable implementation uses Python and DuckDB locally. Cloud Storage,
Pub/Sub, Dataflow/Beam, BigQuery, and IAM are design references only; no GCP
resources are deployed. Input data is synthetic.

## Run on Windows

From the repository folder:

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python member1\generate.py
python member1\ingest.py
python member2\warehouse.py
```

Run `python member1\ingest.py` a second time to verify source files are
skipped and event IDs are not inserted again. Inspect `quarantine`,
`manifest`, `run_audit`, `ref_trip`, and `ref_demand_5min` in
`data\citypulse.duckdb` using DuckDB.

To demonstrate lifecycle validation and backfill, run
`python member2\demo_flag.py`. It temporarily removes a STARTED event from the
refined table, shows the resulting quality flag, restores it from raw events
for 2026-12-01 through 2026-12-10, and rebuilds lifecycle state. Regenerate and
reingest if you want to reset the local data from scratch.

Expected baseline with the default generator: 25,000 trips, 118,991 status
events, and 50,251 GPS messages (including 200 duplicates, 50 invalid
coordinates, and one malformed message). The warehouse should contain
118,991 refined status events and 25,000 reconstructed trips.

## Member documents

- [Data contracts and landing](docs/contracts.md)
- [IAM design](docs/iam.md)
- [Refined model](docs/model.md)
- [BigQuery design SQL](docs/bigquery.sql)
