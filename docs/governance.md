
# CityPulse – Governance, Security and Cost Optimisation

## 1. Architecture and Deployment Status

The current implementation uses a local simulation.

| Component | Technology | Status |
|---|---|---|
| Batch landing | Local file storage | Simulated |
| Streaming ingestion | Python consumer | Simulated |
| Processing | Python | Simulated |
| Warehouse | DuckDB | Simulated |
| Transformation | SQL | Implemented locally |
| Orchestration | Python execution | Simulated |
| Monitoring | Audit tables and logs | Simulated |
| Security | IAM design | Designed, not deployed |

Google Cloud Storage, Pub/Sub, Dataflow and BigQuery are the proposed production equivalents.

## 2. IAM and Access Control

Separate service accounts should be created for:

- Ingestion service: write access to raw datasets.
- Processing service: read raw and write refined datasets.
- Analytics service: read-only access to approved mart datasets.

Analytics users must not be allowed to modify raw or refined datasets.

In BigQuery, grant approved analysts the BigQuery Data Viewer role on the mart dataset and the required BigQuery Job User role at project level.

## 3. Data Security

Rider and driver identifiers should be pseudonymised using SHA-256 hashing before analyst access.

Raw personal identifiers must remain restricted.

Secrets such as database credentials and service account credentials should not be hardcoded in source files.

In a deployed GCP environment, use Secret Manager to protect application secrets.

## 4. Data Quality and Reconciliation

The quality gate validates:

- Orphan payments.
- Duplicate payments.
- Trip count differences.
- Duplicate trip identifiers.

Critical quality failures block trusted mart publication.

Payment mismatches such as unpaid, partially paid and overpaid trips are reported for business review.

## 5. Monitoring and Alerts

| Alert | Condition |
|---|---|
| Backlog | Oldest unacknowledged message exceeds 5 minutes |
| Job failure | Processing or orchestration job fails |
| Freshness | Mart not updated for 1 hour |
| Data quality | Quality gate status becomes BLOCKED |

Cloud Logging and Cloud Monitoring are the proposed GCP services.

## 6. Cost Optimisation

BigQuery partitioning should use suitable business or event dates.

Clustering should use frequently filtered columns such as trip_id, vehicle_id and service_zone.

Partition-filtered queries can reduce the amount of scanned data.

The dataset covers approximately seven days. A one-day partition-filtered query is estimated to scan approximately one-seventh of an equivalent unfiltered date-range scan.

This is an estimate, not a measured BigQuery result.

With BigQuery access, query dry runs can be used to compare bytes processed.

## 7. Failure Recovery

Six failure scenarios were tested:

1. Duplicate message replay.
2. Out-of-order trip status.
3. Late GPS event.
4. Malformed message and invalid coordinates.
5. Partial warehouse load and transaction rollback.
6. Orphan payment detection.

All six failure drills passed.

## 8. Conclusion

The local CityPulse implementation demonstrates data quality controls, payment reconciliation, analytics generation, transactional publishing and recovery handling.

Cloud services are documented as the target architecture but have not been deployed in this local implementation.
