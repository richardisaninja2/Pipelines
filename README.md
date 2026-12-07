# Incremental Orders Load Pipeline

An event-driven incremental ETL pipeline on Google Cloud. When a daily orders CSV lands in a Cloud Storage bucket, a Cloud Run service (FastAPI) cleans the data with pandas, stages it in PostgreSQL, validates row counts, and upserts it into `orders`, `customers` and `products` using `MERGE`.

It is built to be **safe to re-run**: loading the same file twice, or retrying after a failure, does not create duplicates.

The same Docker image runs in three places:

| Where | How | Section |
|---|---|---|
| Google Cloud | Cloud Run, triggered by Eventarc | [Deploy to Cloud Run](#deploy-to-cloud-run) |
| Kubernetes | Deployment + StatefulSet, manifests in `k8s/` | [Run on Kubernetes](#run-on-kubernetes) |
| Your machine | Docker Compose with a local PostgreSQL | [Run locally with Docker Compose](#run-locally-with-docker-compose) |

## What this project demonstrates

- **Incremental loading** driven by a watermark (`max(updated_at)` already in the warehouse) instead of reloading everything each day.
- **Idempotent upserts** with PostgreSQL `MERGE`, so retries and re-uploads are harmless.
- **Data quality handling** for messy real-world input: mixed date formats, inconsistent casing, currency symbols, duplicate rows, missing values.
- **Validation before writing**: staged row counts must match the cleaned data before any merge runs, and invalid rows are flagged rather than silently dropped.
- **Serverless, event-driven design** on GCP: Cloud Storage, Eventarc and Cloud Run, with credentials in Secret Manager and a private (IAM-protected) service.
- **A small, well-defined API** with FastAPI, including health and readiness checks.
- **Containerization** with a slim, non-root Docker image and a Docker Compose stack for local development.
- **Kubernetes deployment**: the API as a Deployment with readiness and liveness probes, PostgreSQL as a StatefulSet with a persistent volume, and configuration in Secrets and ConfigMaps.

## Architecture

```mermaid
flowchart LR
    A[Daily CSV uploaded] --> B[(Cloud Storage bucket)]
    B -- object finalized --> C[Eventarc trigger]
    C -- POST /gcs-event --> D[Cloud Run: FastAPI]
    D -- download file --> B
    D --> E[Clean and validate with pandas]
    E --> F[(PostgreSQL staging tables)]
    F -- counts match --> G[MERGE into products, customers, orders]
    E -- rows with no amount --> H[Flagged orders CSV]
```

**Flow, step by step**

1. A CSV (for example `orders_20261108.csv`) is uploaded to the bucket.
2. Eventarc sends an HTTP POST with the bucket and file name to `/gcs-event`. It sends metadata only, not the file.
3. The service downloads the file from Cloud Storage.
4. The pipeline reads the watermark from the database and keeps only rows with `updated_at >= watermark`.
5. Data is cleaned (see [Data cleaning rules](#data-cleaning-rules)), split into three datasets, and each is written to a temporary staging table.
6. For each staging table, the pipeline compares the row count in the database with the row count in memory. If they match, it runs the `MERGE` and drops the staging table in a single transaction.
7. Load order is **products, customers, then orders**, so an order never lands before its product or customer.
8. The response reports what happened, including the watermark before and after the load.

### On Kubernetes

```mermaid
flowchart LR
    U[kubectl port-forward / curl] --> S[Service: incremental-load]
    S --> P[Deployment: FastAPI Pod]
    P -- DATABASE_URL from Secret --> DB[Service: postgres]
    DB --> SS[StatefulSet: postgres-0]
    SS --- V1[(PersistentVolume: pgdata)]
    CM[ConfigMap: init.sql] -. creates tables on first start .-> SS
    P --- V2[(PersistentVolume: output)]
```

The pipeline code is the same. Files are uploaded to `POST /load` instead of arriving through Eventarc, and the app reaches the database through the `postgres` Service name, which Kubernetes DNS resolves inside the cluster.

## Repository layout

| File | Purpose |
|---|---|
| `incremental_load.py` | The pipeline itself: connection, watermark, cleaning, staging, merging. Usable as a library or from the command line. |
| `main.py` | FastAPI wrapper that exposes the pipeline as a web service. |
| `requirements.txt` | Python dependencies. |
| `Dockerfile` | Builds the service image: Python 3.12 slim, runs as a non-root user, one uvicorn worker. |
| `docker-compose.yml` | Local stack: the API plus PostgreSQL 16, with `init.sql` creating the tables. |
| `init.sql` | Table definitions with primary keys. Used by Docker Compose and copied into `k8s/05-db-schema.yaml`. |
| `k8s/00-secret.yaml` | Secret with the database user, password, name and `DATABASE_URL`. |
| `k8s/05-db-schema.yaml` | ConfigMap holding `init.sql`. |
| `k8s/10-postgres.yaml` | PostgreSQL 16 as a StatefulSet with a 1 Gi persistent volume, plus its Service. |
| `k8s/20-app.yaml` | The API as a Deployment with probes and resource limits, its Service, and a volume for output files. |
| `Procfile` | Start command used only if the image is built with buildpacks instead of the Dockerfile. |
| `incremetal_load.ipynb` | The original notebook prototype the script was converted from. |

## API endpoints

| Method and path | Purpose |
|---|---|
| `GET /health` | Liveness check. Does not touch the database. |
| `GET /ready` | Readiness check. Runs `SELECT 1` against the database. Returns 503 if unreachable. |
| `POST /gcs-event` | Called by Eventarc. Downloads the file named in the event and runs the pipeline. Ignores non-CSV files. |
| `POST /load` | Manual upload of a CSV (multipart form field `file`). Runs the same pipeline. Returns 409 if a row-count check blocks a merge. |

The service needs to be a web server because Cloud Run only runs containers that listen for HTTP requests. A plain script would start, finish and exit, and the deployment would be marked as failed.

### Retry behavior on `/gcs-event`

Eventarc retries any non-2xx response, so the endpoint separates two kinds of failure:

- **Problems a retry cannot fix** (wrong file type, missing column, row-count mismatch) are logged and answered with `200`, so they are not retried forever.
- **Unexpected errors** (database unavailable, download failure) raise an error and return `500`, so Eventarc retries. Retrying is safe because the pipeline is idempotent.

## Input CSV format

Required columns:

`order_id, customer_id, customer_name, email, order_date, product, category, unit_price, total_amount, status, country, updated_at`

Notes:

- `updated_at` must use **one consistent format** across the whole file (for example `2026-11-08 10:54:40`). `order_date` may be in mixed formats.
- `total_amount` and `unit_price` may include a `$` prefix but should not contain thousands separators (no `$1,200.00`).
- `customer_id` must be a whole number with no blanks.
- Product names should be present on every row.

## Data cleaning rules

| Field | Rule |
|---|---|
| Orders: rows | Keep rows with `updated_at >= watermark`. |
| Orders: duplicates | Same `order_id` more than once: the last row in the file wins. |
| Orders: missing `total_amount` | Written to a flagged CSV and excluded from the load. |
| Orders: `order_date` | Parsed from mixed formats into a single date. |
| Orders: `status` / `country` | Lower-case status, upper-case country. |
| Orders: `total_amount` | `$` stripped, converted to a number. |
| Customers: name | Title case. Blank becomes `Missing`. |
| Customers: country / email | Country upper-case. Blank becomes `Missing`. |
| Customers: updates | A `Missing` value never overwrites an existing real value in the database. |
| Products: name / category | Title case, applied **before** duplicates are removed, so differently-capitalized names collapse into one row. |
| Products: `unit_price` | `$` stripped, converted to a number. |

## Design decisions

**Watermark from the database, not the file name.** The cutoff is the newest `updated_at` already in `orders`. A date in a file name is easy to get wrong (late files, re-uploads), while the table always reflects what has actually been loaded.

**`>=` instead of `>` on the watermark.** Rows tied with the last loaded timestamp are reprocessed, not skipped. This is safe because the `MERGE` is idempotent. The trade-off is that a re-run reloads the few rows at the boundary.

**Staging tables plus a count check.** Data is written to a temporary table first, and the merge only runs if the staged count equals the in-memory count. A mismatch is logged and the merge is skipped, so a partial or corrupted write never reaches the real tables.

**`MERGE` for upserts.** New rows are inserted and existing rows updated in one statement, so re-running a file converges to the same result.

**Merge and cleanup in one transaction.** Each `MERGE` and its `DROP TABLE` run together, so a failure mid-merge leaves the target table untouched.

**Invalid rows are flagged, not discarded.** Orders with no amount are written to `flagged_<file>.csv` so they can be inspected.

**Secrets and access.** The database URL is stored in Secret Manager and injected as an environment variable. The service is private and only callable by identities with the Cloud Run Invoker role.

**One request at a time.** The staging tables have fixed names, so two loads running at once would overwrite each other's staged rows. Everywhere it runs, the service is limited to one load at a time: `--concurrency 1` on Cloud Run, `--workers 1` in the Dockerfile, and `replicas: 1` with the `Recreate` update strategy on Kubernetes (so an old and a new Pod never overlap during a rollout). Giving each run its own staging table names would remove this limit.

**PostgreSQL as a StatefulSet, the API as a Deployment.** The API keeps no state, so any copy can replace another. The database must keep its data, so the StatefulSet gives its Pod a stable name (`postgres-0`) and its own volume (`pgdata-postgres-0`) that is reattached whenever the Pod is replaced.

**Probes use the existing endpoints.** Kubernetes uses `/ready` (which checks the database) as the readiness probe, so the Pod receives no traffic until the database is reachable, and `/health` as the liveness probe, so a hung process is restarted. An init container also waits for PostgreSQL before the app starts, like `depends_on` with a health check in Compose.

## Database requirements

- **PostgreSQL 15 or newer** (the `MERGE` statement was added in 15).
- Three existing tables with these columns:

| Table | Columns |
|---|---|
| `orders` | `order_id` (text), `customer_id` (integer), `order_date` (date), `product`, `status`, `country`, `total_amount` (double precision), `updated_at` (timestamp) |
| `customers` | `customer_id` (integer), `customer_name`, `email`, `country` |
| `products` | `product`, `category`, `unit_price` |

`init.sql` creates all three tables with `order_id`, `customer_id` and `product` as primary keys, so duplicate rows can never be created. Docker Compose and Kubernetes run it automatically the first time the database starts with an empty volume.

## Configuration

| Variable | Required | Description |
|---|---|---|
| `DATABASE_URL` | Yes | `postgresql://USER:PASSWORD@HOST:5432/DBNAME`. For Cloud SQL: `postgresql://USER:PASSWORD@/DBNAME?host=/cloudsql/PROJECT:REGION:INSTANCE`. Special characters in the password must be URL-encoded (`@` becomes `%40`). |
| `OUTPUT_DIR` | No | Where flagged-orders files and the error log are written. Defaults to `/tmp`. Docker Compose sets `/tmp/output` (mounted to `./output`); Kubernetes sets `/data` (a persistent volume). |

## Run locally

Requires Python 3.10 or newer.

```bash
pip install -r requirements.txt
echo 'DATABASE_URL=postgresql://USER:PASSWORD@HOST:5432/DBNAME' > .env

# run the pipeline directly on a file
python incremental_load.py orders_20261108.csv

# or run the web service and upload through the API
uvicorn main:app --reload
curl -X POST -F "file=@orders_20261108.csv" http://localhost:8000/load
```

## Run locally with Docker Compose

Requires Docker Desktop. This starts the API and a PostgreSQL 16 database, and creates the tables from `init.sql`.

```bash
docker compose up --build
curl http://localhost:8080/ready
curl -X POST -F "file=@orders_20261023.csv" http://localhost:8080/load
docker compose down -v      # stop and wipe the local database
```

Flagged-orders files and `error_log.txt` appear in `./output`.

## Run on Kubernetes

Tested on Docker Desktop's built-in Kubernetes (kubeadm cluster, single node). The manifests use the image built by Docker Compose with `imagePullPolicy: Never`, so no image registry is needed.

**1. Create a cluster.** In Docker Desktop, open **Kubernetes** and choose **Create cluster**, then **Kubeadm**. Check it:

```bash
kubectl config use-context docker-desktop
kubectl get nodes          # one node, STATUS Ready
```

**2. Build the image.**

```bash
docker compose build       # produces incremetntal_load_pipeline-api:latest
```

**3. Deploy everything.**

```bash
kubectl apply -f k8s/
kubectl get pods -w        # wait for postgres-0 and incremental-load-... to show 1/1 Running
```

**4. Connect and load data.** Keep the port-forward running in one terminal and use another for requests. On Windows PowerShell, type `curl.exe` instead of `curl`.

```bash
kubectl port-forward svc/incremental-load 8080:80

curl http://localhost:8080/ready
curl -X POST -F "file=@orders_20261023.csv" http://localhost:8080/load
curl -X POST -F "file=@orders_20261024.csv" http://localhost:8080/load
curl -X POST -F "file=@orders_20261025.csv" http://localhost:8080/load
```

The interactive API docs are at `http://localhost:8080/docs` while the port-forward runs.

**5. Inspect.**

```bash
kubectl exec -it postgres-0 -- psql -U pipeline -d orders_db \
  -c "select count(*), max(updated_at) from orders;"
kubectl exec deploy/incremental-load -- ls /data      # flagged files and error log
kubectl logs deploy/incremental-load
```

**6. Test self-healing.** Delete a Pod and watch its controller replace it. Because PostgreSQL's data is on a persistent volume, the row count is the same afterwards.

```bash
kubectl delete pod postgres-0
kubectl get pods -w
```

**After a code change:** run `docker compose build`, then `kubectl rollout restart deployment/incremental-load`.

**Clean up:** `kubectl delete -f k8s/` removes everything except the database volume. To wipe the data too, run `kubectl delete pvc pgdata-postgres-0`.

### Results on Kubernetes

Loading the three sample files in order. Each load starts from the watermark the previous one left in the database:

| File | Watermark before | Watermark after | Rows in file | Orders loaded |
|---|---|---|---|---|
| `orders_20261023.csv` | `1900-01-01` (empty table) | `2026-10-23 23:58:25` | 98 | 95 |
| `orders_20261024.csv` | `2026-10-23 23:58:25` | `2026-10-24 23:58:40` | 102 | 95 |
| `orders_20261025.csv` | `2026-10-24 23:58:40` | `2026-10-25 23:37:09` | 100 | 98 |

Re-uploading a file that was already loaded adds no duplicate rows.

## Deploy to Cloud Run

```bash
PROJECT_ID="your-project-id"
REGION="us-central1"

gcloud config set project $PROJECT_ID
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com secretmanager.googleapis.com eventarc.googleapis.com

# store the database URL as a secret
echo -n "postgresql://USER:PASSWORD@HOST:5432/DBNAME" | gcloud secrets create DATABASE_URL --data-file=-

# build from source (uses the Dockerfile) and deploy as a private service
gcloud run deploy incremental-load \
  --source . \
  --region $REGION \
  --concurrency 1 \
  --memory 1Gi \
  --timeout 900 \
  --no-allow-unauthenticated \
  --set-secrets DATABASE_URL=DATABASE_URL:latest
```

### Permissions

Let `PROJECT_NUMBER` be your project's number. The default compute service account is `PROJECT_NUMBER-compute@developer.gserviceaccount.com`.

| Principal | Role | Where | Why |
|---|---|---|---|
| Compute service account | Secret Manager Secret Accessor | The `DATABASE_URL` secret | Service reads the database URL |
| Compute service account | Storage Object Viewer | The bucket | Service downloads the CSV |
| Compute service account | Eventarc Event Receiver, Cloud Run Invoker | Project | Trigger can call the service |
| `service-PROJECT_NUMBER@gs-project-accounts.iam.gserviceaccount.com` | Pub/Sub Publisher | Project | Cloud Storage can publish events |

### Create the trigger

The bucket and the trigger must be in the same region.

```bash
gcloud eventarc triggers create incremental-load-trigger \
  --location=$REGION \
  --destination-run-service=incremental-load \
  --destination-run-region=$REGION \
  --destination-run-path=/gcs-event \
  --event-filters="type=google.cloud.storage.object.v1.finalized" \
  --event-filters="bucket=YOUR_BUCKET" \
  --service-account=PROJECT_NUMBER-compute@developer.gserviceaccount.com
```

The path `/gcs-event` must match the endpoint in `main.py` exactly. Without it, Eventarc posts to `/`, which does not exist.

### Watching runs

```bash
gcloud run services logs read incremental-load --region $REGION --limit 100
```

A successful run logs `Processing gs://...`, the watermark, one `local=... staged=...` line per table, and finally `Loaded gs://...`.

## Example response

Illustrative shape of a successful load (values are examples):

```json
{
  "source": "gs://your-bucket/incoming/orders_20261108.csv",
  "file_name": "orders_20261108.csv",
  "file_date": "2026-11-08",
  "watermark": "2026-10-25 23:10:00",
  "new_watermark": "2026-11-08 10:54:40",
  "rows_in_file": 100,
  "new_valid_orders": 82,
  "flagged_orders": 7,
  "flagged_file": "/tmp/flagged_orders_20261108.csv",
  "orders":    { "merged": true, "local_count": 82, "staged_count": 82 },
  "products":  { "merged": true, "local_count": 12, "staged_count": 12 },
  "customers": { "merged": true, "local_count": 28, "staged_count": 28 },
  "success": true
}
```

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `Permission denied on secret ... DATABASE_URL` | The service account cannot read the secret. Grant it Secret Manager Secret Accessor on the secret, then deploy a new revision. |
| `storage.objects.get` denied (403) when processing a file | The service account cannot read the bucket. Grant Storage Object Viewer on the bucket. |
| `Could not parse SQLAlchemy URL` | `DATABASE_URL` is empty or malformed: stray quotes or spaces, wrong prefix, or an unencoded special character in the password. Fix the secret value and deploy a new revision. |
| Trigger fires but nothing loads, 404 in logs | The trigger's service URL path is wrong. It must be `/gcs-event`. |
| Trigger never fires | The bucket and the trigger are in different regions, or the Cloud Storage service agent lacks Pub/Sub Publisher. |
| `syntax error at or near "MERGE"` or similar | The database is older than PostgreSQL 15. |
| `MERGE command cannot affect row a second time` | Two source rows share the same key (for example product names that differ only by case, if the cleaning step is changed). |
| Response status 409 on `/load` | A row-count check blocked a merge. See `error_log.txt` and the logs. |
| Changes to code or secrets have no effect | Running instances keep old values. Deploy a new revision. |
| `kubectl`: connection to `localhost:8080` refused | `kubectl` has no cluster selected, or the cluster was never created. Create it in Docker Desktop, then run `kubectl config use-context docker-desktop`. |
| Pod shows `ErrImageNeverPull` | The cluster cannot see the local image. Check the name with `docker images` and that the cluster type is kubeadm, not kind. |
| Pod shows `CrashLoopBackOff` | Run `kubectl logs deploy/incremental-load` for the app's error and `kubectl describe pod <name>` for events. |
| Kubernetes: `relation "orders" does not exist` | `init.sql` only runs on an empty volume. Delete the StatefulSet and `pgdata-postgres-0` volume, then apply again (this wipes the data). |

## Known limitations and possible improvements

- **No automated tests** yet. The transform functions (`build_orders`, `build_customers`, `build_products`) are pure and would be straightforward to unit test.
- **Merges are separate transactions** for products, customers and orders. A failure partway can leave an earlier table loaded. A re-run heals it, but running all three in one transaction would make the load all-or-nothing.
- **Rejected files are only visible in logs.** A row-count mismatch or missing column returns a success status to Eventarc so it is not retried, but there is no alert. A load-log table and failure alerts would close this gap.
- **Flagged rows on Cloud Run are written to ephemeral disk** (`/tmp`), which is lost when the instance recycles. Writing them to a bucket would preserve them. (Docker Compose and Kubernetes keep them on a mounted volume.)
- **Only one load at a time** because of the fixed staging table names (see [Design decisions](#design-decisions)), so the Kubernetes Deployment cannot be scaled past one replica yet.
- **The Kubernetes setup is for local use.** The Secret holds a development password in plain text, and the image is not pushed to a registry. A shared cluster would need a registry, a secret manager and an Ingress.
- **Customers are built from every row in the file** with the first occurrence winning, regardless of `updated_at`.
- **Product names in `orders`** are not normalized the same way as in `products`, so a join on product name can miss if the source casing varies.
- **Duplicate customer identities** (different IDs, same person) are not resolved. A canonical customer ID in a view would handle this without altering source IDs.
