# CityPulse: Real-Time Mobility Data Engineering

CityPulse is a real-time mobility data engineering project that simulates data ingestion, stream processing, warehouse refinement, payment reconciliation, data quality validation, analytics, and governance.

The project uses Python and DuckDB for local execution. Google Cloud services are documented as a target architecture; no GCP resources are deployed.

## Team Responsibilities

### Member 1 – Data Generation and Ingestion
- Deterministic synthetic data generation.
- Checksum-tracked raw data landing.
- Event contracts and schema validation.
- Quarantine and replay-safe ingestion.
- Duplicate detection.

### Member 2 – Data Transformation and Warehouse
- Idempotent event refinement.
- Trip lifecycle reconstruction.
- Five-minute demand aggregation.
- Controlled date-range backfill.
- Refined warehouse tables.

### Member 3 – Reconciliation, Quality and Analytics
- Payment reconciliation: PAID, PARTIAL, OVERPAID and UNPAID.
- Critical data quality checks.
- Quality gate to block trusted marts when critical checks fail.
- Ten analytical CSV reports.
- Governance and cost optimization documentation.
- Six failure-recovery drills.

## Technology Stack

- Python
- DuckDB
- SQL
- CSV and JSON
- Git and GitHub

## Project Structure

```text
CityPulse/
├── member1/
│   ├── generate.py
│   └── ingest.py
├── member2/
│   ├── demo_flag.py
│   └── warehouse.py
├── member3/
│   ├── publish.py
│   └── drills.py
├── docs/
│   ├── results.md
│   └── governance.md
├── data/
│   ├── source/
│   ├── outputs/
│   └── citypulse.duckdb
├── common.py
├── requirements.txt
└── README.md
```

## Setup and Execution

Run these commands from the repository folder in PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

### Execute the baseline pipeline

```powershell
python member1/generate.py
python member1/ingest.py
python member2/warehouse.py
python member3/publish.py
```

### Run failure-recovery drills

```powershell
python member3/drills.py
```

The drills test duplicate replay, out-of-order events, late GPS events, poison messages, transaction rollback and orphan-payment quality-gate blocking.

After running the drills, restore the clean baseline by regenerating and executing the pipeline:

```powershell
Remove-Item -Recurse -Force data
python member1/generate.py
python member1/ingest.py
python member2/warehouse.py
python member3/publish.py
```

## Payment Reconciliation Results

| Payment status | Count |
|---|---:|
| PAID | 20,074 |
| PARTIAL | 779 |
| OVERPAID | 434 |
| UNPAID | 697 |

## Data Quality Gate

The baseline quality gate passed all critical checks:

- Orphan payments: 0
- Duplicate payments: 0
- Trip count gap: 0
- Duplicate trips: 0

## Analytics Outputs

Member 3 generates ten analytical CSV reports:

1. Demand by five-minute window.
2. Wait and trip duration.
3. Vehicle utilisation.
4. Cancellation analysis.
5. Driver shift performance.
6. Revenue analysis.
7. Late-event analysis.
8. Service incident analysis.
9. Demand and supply imbalance.
10. Pipeline scorecard.

All reports are generated under `data/outputs/`.

## Documentation

- [Analytics Results](docs/results.md)
- [Governance and Cost Optimization](docs/governance.md)
- [Data Contracts and Landing](docs/contracts.md)
- [IAM Design](docs/iam.md)
- [Refined Data Model](docs/model.md)
- [BigQuery Design SQL](docs/bigquery.sql)

## Cloud Architecture Note

Cloud Storage, Pub/Sub, Dataflow/Beam, BigQuery, and IAM are documented as target GCP services. The current implementation is a local Python and DuckDB simulation.

Input data is synthetic and intended for demonstrating data engineering concepts.
