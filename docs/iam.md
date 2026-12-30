# Member 1: GCP IAM design

These are least-privilege design recommendations, not deployed resources.
The local DuckDB simulation does not authenticate to GCP.

| Principal | Access |
|---|---|
| `sa-ingest` | Create objects in the raw Cloud Storage bucket and publish to the required Pub/Sub topics |
| `sa-process` | Read raw objects, consume subscriptions, and write the raw/refined processing datasets |
| Analyst group | Read approved mart datasets and run query jobs; no write access to raw or refined data |

Create separate service accounts for ingestion and processing. Grant bucket
and dataset permissions at the narrowest practical resource scope; avoid
project-wide editor roles. The Pub/Sub service agent needs permission to
publish to the dead-letter topic and to forward messages from the subscription.
Keep credentials and API secrets in Secret Manager, never in the repository or
local `.env` files.

For production, restrict sensitive identifiers in analyst-facing datasets
(for example, omit rider IDs or expose a separately governed pseudonymous key),
and audit access through Cloud Logging. No service-account key files should be
created for this project.
