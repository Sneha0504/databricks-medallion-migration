# Step 0 — Databricks Free Edition platform notes

These notes record what Databricks Free Edition can and cannot do, so the rest of
the project is designed to fit inside it. Sources are the official Databricks docs
(read on 2026-12-16):

- Free Edition limitations — https://docs.databricks.com/aws/en/getting-started/free-edition-limitations (page last updated 2026-11-16)
- Serverless compute limitations — https://docs.databricks.com/aws/en/compute/serverless/limitations (page last updated 2026-11-23)

Free Edition replaced the old Community Edition in June 2025.

## Compute
- **Serverless only.** Free Edition users only have access to serverless compute.
  Custom clusters / custom compute configurations are not supported.
- **SQL warehouse:** one SQL warehouse, limited to a `2X-Small` cluster size.
- **Jobs:** a maximum of **5 concurrent job tasks** per account.
- **Lakeflow pipelines:** one active pipeline per pipeline type.
- **Quota:** if you exceed your compute quota, the workspace compute is shut down
  for the rest of the day (in extreme cases the rest of the month). Your data and
  settings are not deleted. The docs do not publish an exact daily budget number.
- **Serverless max runtime:** 7 days per run; longer runs are terminated.

## Storage and data access
- **No custom workspace storage locations.** One workspace and one metastore per
  account.
- **Use Unity Catalog.** External data sources must be reached through Unity
  Catalog; cloud storage is reached through external locations.
- **DBFS access is limited.** Use **Unity Catalog volumes** or workspace files
  instead of the DBFS root. This is why the project uploads the raw CSVs into a UC
  volume rather than DBFS.
- Serverless file formats for writes include CSV, JSON, AVRO, DELTA, PARQUET, ORC,
  TEXT, XML, ICEBERG and others; Postgres/MySQL/Snowflake/BigQuery are read-only
  sources.

## Networking
- **Outbound internet is restricted** to a limited set of trusted domains (the doc
  does not publish the list). This is why data must be uploaded into the workspace
  rather than pulled from the internet at run time.

## Languages
- **Python and SQL** are the usable languages. **R and Scala are not supported.**
  This project uses PySpark + Spark SQL only, so it fits.
- Serverless uses Spark Connect APIs only (no Spark RDD APIs), ANSI mode is on by
  default, and the default session time zone is UTC.

## Notable unsupported features (that affect design)
- Global temporary views are not supported — write shared results to a Unity
  Catalog table or use session-scoped temp views.
- Compute policies, compute-scoped init scripts and libraries, instance pools.
- `CACHE TABLE` / `REFRESH TABLE` / `df.checkpoint()` and related cache APIs.
- Structured Streaming is limited to `Trigger.AvailableNow()`.
- Spark UI is not available (use the query profile instead).

## Databricks CLI and asset bundles — tested here
- The official Free Edition and serverless limitation pages do **not** say anything
  about the Databricks CLI or asset bundles one way or the other.
- **On this build machine the Databricks CLI is not installed** (`which databricks`
  returned nothing) and there is no Free Edition workspace/token configured here.
  So **CLI and bundle authentication to Free Edition were not tested or proven.**
- Because of that, this project does **not** claim working CLI/bundle deployment.
  The `databricks.yml` bundle and CLI steps are written so they *could* be run by
  someone with a Free Edition account, but they are clearly marked as not executed
  here. See `docs/what_ran_where.md` and `RESUME_CLAIMS.md` for the honest status.

## What this means for the project design
1. All medallion code is plain PySpark + Spark SQL writing **Delta** tables, which
   runs the same locally (with `delta-spark`) and on Databricks serverless.
2. Table naming follows `catalog.schema.table` with separate `bronze`, `silver`,
   and `gold` schemas, so it maps straight onto Unity Catalog. Locally we emulate
   this with a local metastore / database naming.
3. The legacy "platform" uses **DuckDB** (PostgreSQL-in-Docker was not available on
   this machine — Docker is not installed), which the spec allows as a fallback.
4. Everything that needs a real Databricks workspace (UC grants/tags, the scheduled
   serverless job, the volume upload) is written and documented but run locally /
   marked as not executed on Databricks, so no capability is over-claimed.
