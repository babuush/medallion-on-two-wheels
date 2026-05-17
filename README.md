# medallion-on-two-wheels

A lakehouse data engineering project ingesting real bike-share trip data from 5 US city operators, processing it through a medallion architecture (raw, bronze, silver, gold), and serving business analytics via dbt models. ~25M rows in POC mode; designed to scale to 120-150M rows across the full 2020-2026 window.

---

## Architecture Decisions

Major design decisions are documented as ADRs in [DECISIONS.md](DECISIONS.md). Each entry captures the context, alternatives considered, trade-offs accepted, and conditions that would trigger reconsidering the decision.

---

## Architecture

The stack is grouped into six layers. Orchestration drives compute, compute reads and writes storage through a shared Iceberg REST catalog, quality runs inside compute, and observability scrapes everything out-of-band.

```mermaid
flowchart TB
    subgraph sources["Sources (public S3)"]
        SRC1["citibike_nyc"]
        SRC2["citibike_jc"]
        SRC3["divvy"]
        SRC4["capitalbikeshare"]
        SRC5["baywheels"]
    end

    subgraph orchestration["Orchestration"]
        AF["Apache Airflow 2.9.3"]
    end

    subgraph compute["Compute"]
        SPARK["PySpark 3.5.4"]
        DBT["dbt 1.8 (dbt-spark)"]
    end

    subgraph storage["Storage"]
        MINIO["MinIO (S3-compatible)"]
        ICE["Apache Iceberg tables"]
        REST["Iceberg REST Catalog"]
    end

    subgraph quality["Data Quality"]
        INLINE["Inline PySpark rules (JVM-only)"]
        GE["Great Expectations 0.18 (advisory)"]
    end

    subgraph observability["Observability"]
        PROM["Prometheus"]
        GRAF["Grafana"]
        STATSD["statsd-exporter"]
        MEXP["manifest-exporter"]
    end

    sources -->|"HTTPS pulls"| compute
    AF -->|"submits jobs"| compute
    compute -->|"reads/writes via REST"| storage
    REST --- ICE
    ICE --- MINIO
    compute --> quality
    quality -->|"reports + HTML docs"| MINIO

    STATSD -.->|"scrapes Airflow StatsD"| AF
    MEXP -.->|"polls ops.*_manifest"| REST
    PROM -.->|"scrapes :9102, :9103, exporters"| STATSD
    PROM -.->|"scrapes"| MEXP
    GRAF -.->|"queries"| PROM
```

The split between **orchestration**, **compute**, and **storage** is the load-bearing choice. Airflow owns scheduling, retries, and inter-DAG triggering, but never touches data; PySpark and dbt own all read/write logic and run as ephemeral submissions; MinIO plus Iceberg own durable state. Swapping any one layer (e.g. moving from MinIO to S3, or adding Trino as a second compute engine) does not require touching the others, because every reader and writer goes through the Iceberg REST catalog rather than direct file paths.

The **data quality** layer sits inside compute rather than as a separate service. Inline PySpark `when/otherwise` rules act as the gate (rows that fail critical rules divert to `silver.trips_quarantine`); Great Expectations runs as an advisory pass that never blocks the write and publishes HTML data docs for stakeholders. This two-tier split is deliberate: GE on a 10M+ row cached DataFrame OOMs the executor (see [POC Limitations](#poc-limitations) and ADR-005), so the gate must be cheap and JVM-resident.

The **observability** layer scrapes out-of-band: statsd-exporter bridges Airflow's StatsD emitter to Prometheus, and a custom manifest-exporter polls the five `ops.*_manifest` Iceberg tables every 30s for row counts, freshness, and quarantine ratios. Nothing in the data path depends on observability being up.

---

## Pipeline Flow

```mermaid
flowchart LR
    subgraph sources["5 Source Buckets (S3)"]
        S1[citibike NYC]
        S2[citibike JC]
        S3[Divvy Chicago]
        S4[Capital Bikeshare DC]
        S5[Bay Wheels SF]
    end

    subgraph ingest["DAG 1: ingest_raw"]
        I1[manifest check]
        I2[download + unzip]
        I3[schema validate]
        I4[upload to MinIO]
    end

    subgraph raw["MinIO raw/"]
        R1[raw CSVs by source/year/month]
    end

    subgraph bronze_dag["DAG 2: bronze_load"]
        B1[PySpark append-only write]
    end

    subgraph bronze_layer["bronze.trips"]
        BR[Iceberg, partitioned by city + month]
    end

    subgraph pii_dag["DAG 3: pii_fabrication"]
        P1[Faker gen riders]
        P2[assign rider_sk to trips]
    end

    subgraph silver_dag["DAG 4: silver_transform"]
        SL1[type cast + UTC]
        SL2[quality gate]
        SL3[PII join]
        SL4[build dimensions]
        SL5[dbt snapshot stations SCD2]
    end

    subgraph silver_layer["silver.*"]
        SI1[trips 25M rows]
        SI2[trips_quarantine 17K rows]
        SI3[stations 5010 rows]
        SI4[riders 4950 rows]
        SI5[bikes 12 rows]
        SI6[operators 5 rows]
    end

    subgraph gold_dag["DAG 5: gold_aggregate"]
        G1[dbt run gold models]
        G2[dbt docs generate]
        G3[upload catalog to MinIO]
    end

    subgraph gold_layer["gold.* (7 tables)"]
        GL1[demand_patterns]
        GL2[station_utilization]
        GL3[ridership_growth]
        GL4[rider_behavior_segments]
        GL5[electrification_trends]
        GL6[seasonal_demand]
        GL7[operational_efficiency_metrics]
    end

    subgraph obs["Observability"]
        O1[Prometheus]
        O2[Grafana dashboards]
        O3[manifest-exporter]
        O4[statsd-exporter]
    end

    sources --> ingest --> raw --> bronze_dag --> bronze_layer
    bronze_layer --> pii_dag --> silver_dag --> silver_layer
    silver_layer --> gold_dag --> gold_layer
    gold_dag --> obs
    silver_dag --> obs
```

Each DAG triggers the next via `TriggerDagRunOperator` on `ALL_DONE`.

---

## Stack Justification

| Tool | Problem It Solves |
|------|-------------------|
| **MinIO** | S3-compatible object storage; decouples storage from compute, open-source |
| **Apache Iceberg** | ACID transactions, schema evolution, hidden partitioning, time travel, snapshot isolation on object storage |
| **PySpark** | Distributed compute for 100 GB+ data; native Iceberg read/write |
| **dbt** | SQL-based gold transforms with lineage tracking, tests, and auto-generated catalog |
| **Great Expectations** | Declarative data quality contracts with per-row severity tags |
| **Airflow** | DAG orchestration with retries, dependency management, manifest-based idempotency |
| **Prometheus + Grafana** | SLI/SLO monitoring: quarantine rate, DAG success rate, data freshness |
| **Faker** | Synthetic PII generation at scale for realistic rider profiles |
| **Docker Compose** | Reproducible single-host environment for all services |

---

## Data Sources

| City | Operator | Source System | Compressed | Est. Full Rows |
|------|----------|---------------|-----------|----------------|
| New York City | Citi Bike | `citibike_nyc` | ~21 GB | ~102M |
| Jersey City | Citi Bike | `citibike_jc` | ~21 GB (shared bucket) | included above |
| Chicago | Divvy | `divvy` | ~1.27 GB | ~20M |
| Washington DC | Capital Bikeshare | `capitalbikeshare` | ~1.03 GB | ~15M |
| San Francisco | Bay Wheels | `baywheels` | ~726 MB | ~10M |
| **Total** | | | **~24 GB compressed** | **~120-150M** |

### Known File Quirks

| Source | Quirk |
|--------|-------|
| citibike_nyc 2020-2023 | Yearly ZIPs contain monthly CSVs and possible nested folders; ingest reads flat CSVs only |
| citibike_nyc 2024+ | Months split into `part1.csv` through `part4.csv` |
| citibike_jc | Mix of `.csv.zip` and `.zip` extensions; `JC-202207-citbike-tripdata.csv.zip` has a typo (missing `i`) |
| baywheels | Mix of `.csv.zip` and `.zip`; `202211-baywheeels-tripdata.csv.zip` has triple-e typo |
| divvy | New unified schema starts 202004 (not 202001) |

### Unified Source Schema (post-2020)

```
ride_id, rideable_type, started_at, ended_at,
start_station_name, start_station_id, end_station_name, end_station_id,
start_lat, start_lng, end_lat, end_lng, member_casual
```

---

## Storage Layout

### MinIO Buckets

```
raw/                         # untouched source CSVs
  citibike_nyc/
    2024/
      2024-01/
        202401-citibike-tripdata-part1.csv
  citibike_jc/2024/2024-04/...
  divvy/2024/2024-01/...
  capitalbikeshare/2024/2024-01/...
  baywheels/2024/2024-01/...

ge-docs/                     # quality reports
  validations/{source}/{run_id}.json
  data_docs/{source}/latest.html
  dbt-catalog/catalog.json
  dbt-catalog/manifest.json
```

### Iceberg Tables

All Iceberg tables live in the `lakehouse` catalog backed by `iceberg-rest` (REST catalog) with MinIO as the file store.

| Namespace | Table | Partition | Rows (POC) |
|-----------|-------|-----------|-----------|
| `bronze` | `trips` | `(city, months(started_at_ts))` | ~25.4M |
| `silver` | `trips` | `(city, months(started_at))` | ~25.4M |
| `silver` | `trips_quarantine` | `(city, months(ingestion_timestamp))` | ~17.7K |
| `silver` | `stations` | none | 5,010 |
| `silver` | `riders` | none | 4,950 |
| `silver` | `bikes` | none | 12 |
| `silver` | `operators` | none | 5 |
| `gold` | `demand_patterns` | `identity(city)` | 840 |
| `gold` | `station_utilization` | `identity(city)` | 5,010 |
| `gold` | `ridership_growth` | `identity(city)` | 39 |
| `gold` | `rider_behavior_segments` | `identity(city)` | 20 |
| `gold` | `electrification_trends` | `identity(city)` | 76 |
| `gold` | `seasonal_demand` | `identity(city)` | 17 |
| `gold` | `operational_efficiency_metrics` | `identity(city)` | 5 |
| `ops` | `ingestion_manifest` | none | per-file |
| `ops` | `bronze_manifest` | none | per-file |
| `ops` | `pii_manifest` | none | per-phase/city |
| `ops` | `silver_manifest` | none | per-source/table |
| `ops` | `gold_manifest` | none | per-table/city |

### `ops.*_manifest` Semantics

Each manifest table tracks idempotency and row counts for its layer. Re-running a DAG skips already-processed work by checking manifest status before submitting Spark jobs.

| Manifest | Keyed On | Status Values |
|----------|----------|---------------|
| `ops.ingestion_manifest` | `(filename, source_system)` | `pending / success / failed` |
| `ops.bronze_manifest` | `(source_file, source_system)` | `pending / success / failed` |
| `ops.pii_manifest` | `(source_system, phase)` | `riders_generated / trips_assigned` |
| `ops.silver_manifest` | `(source_system, target_table)` | `success` + `max_ingestion_ts` watermark |
| `ops.gold_manifest` | `(gold_table, city, silver_snapshot_id)` | `success` |

---

## Data Dictionary

### `silver.trips` Columns

| Column | Type | Description |
|--------|------|-------------|
| `ride_id` | STRING | Source ride identifier, preserved from raw |
| `rideable_type` | STRING | `classic_bike`, `electric_bike`, or `docked_bike` |
| `started_at` | TIMESTAMP | Trip start, UTC |
| `ended_at` | TIMESTAMP | Trip end, UTC |
| `trip_duration_minutes` | DOUBLE | `(ended_at - started_at)` in minutes |
| `start_station_name` | STRING | Departure station name; may be null |
| `start_station_id` | STRING | Departure station source ID; may be null |
| `end_station_name` | STRING | Arrival station name; may be null |
| `end_station_id` | STRING | Arrival station source ID; may be null |
| `start_lat` | DOUBLE | Departure latitude |
| `start_lng` | DOUBLE | Departure longitude |
| `end_lat` | DOUBLE | Arrival latitude |
| `end_lng` | DOUBLE | Arrival longitude |
| `member_casual` | STRING | `member` or `casual` |
| `city` | STRING | `nyc`, `jc`, `chicago`, `dc`, or `sf` |
| `operator` | STRING | `citibike`, `divvy`, `capital_bikeshare`, or `baywheels` |
| `rider_sk` | BIGINT | FK to `silver.riders`; behavior-aware assignment: `range_start(rider_type) + pmod(hash(ride_id), range_size(rider_type))` where `rider_type` is classified per trip from `member_casual` + day-of-week + hour + duration, mapped to a contiguous per-type rider_sk block within the city pool |
| `station_start_sk` | BIGINT | FK to `silver.stations`; `abs(hash(city \|\| start_station_id))` |
| `station_end_sk` | BIGINT | FK to `silver.stations`; `abs(hash(city \|\| end_station_id))` |
| `bike_sk` | BIGINT | FK to `silver.bikes`; `abs(hash(city \|\| operator \|\| rideable_type))` |
| `operator_sk` | BIGINT | FK to `silver.operators`; 1-based static index |
| `source_file` | STRING | Source CSV filename from MinIO raw layer |
| `ingestion_timestamp` | TIMESTAMP | When bronze row was ingested |
| `silver_processed_at` | TIMESTAMP | When this silver row was written |
| `quality_warnings` | ARRAY(STRING) | Warning rule names triggered; empty array = no warnings |

**`quality_warnings` values:**

| Value | Meaning |
|-------|---------|
| `duration_over_12h` | `trip_duration_minutes > 720` |
| `duration_non_positive` | `trip_duration_minutes <= 0` |
| `invalid_member_casual` | Value not in `{member, casual}` |
| `invalid_rideable_type` | Value not in `{classic_bike, electric_bike, docked_bike}` |
| `null_start_station_name` | `start_station_name IS NULL` |
| `null_end_station_name` | `end_station_name IS NULL` |

Rows diverted to `silver.trips_quarantine` (critical failures) carry a `failure_reasons` column with analogous values: `null_ride_id`, `null_started_at`, `null_ended_at`, `started_after_ended`.

### `silver.stations` Columns

| Column | Type | Description |
|--------|------|-------------|
| `station_sk` | BIGINT | `abs(hash(city \|\| source_station_id))` |
| `source_station_id` | STRING | Raw station ID from source data |
| `station_name` | STRING | Name from latest non-null observation: `max_by(station_name, observation_ts)` |
| `city` | STRING | City code |
| `operator_sk` | BIGINT | FK to `silver.operators` |
| `lat` | DOUBLE | Latitude from latest non-null observation: `max_by(lat, observation_ts)`. Stations that physically moved during the data window resolve to their most recent location; full history kept in `silver.stations_scd2` snapshot |
| `lng` | DOUBLE | Longitude from latest non-null observation: `max_by(lng, observation_ts)` |
| `first_seen_at` | TIMESTAMP | Earliest trip referencing this station |
| `last_seen_at` | TIMESTAMP | Latest trip referencing this station |

### `silver.riders` Columns (fabricated PII)

| Column | Type | Description |
|--------|------|-------------|
| `rider_sk` | BIGINT | Globally unique; per-city offset: nyc=1M, jc=2M, chicago=3M, dc=4M, sf=5M. Within each city pool, rider_sk values are allocated in contiguous blocks per `rider_type` so trip assignment stays a JVM-only arithmetic lookup |
| `first_name`, `last_name`, `email`, `phone`, `address` | STRING | Faker `en_US` generated |
| `dob` | DATE | Faker |
| `payment_method`, `card_last_four` | STRING | Faker |
| `membership_tier` | STRING | `casual`, `monthly`, or `annual` |
| `signup_date` | DATE | Faker |
| `home_city` | STRING | City pool this rider belongs to |
| `rider_type` | STRING | `commuter`, `tourist`, `casual`, or `fitness`. Per-city mix: 40 / 35 / 15 / 10 percent. Drives behavior-aware trip assignment in `silver.trip_rider_map` |

### Gold Tables

| Table | Rows | Business Question |
|-------|------|-------------------|
| `demand_patterns` | 840 | Peak/off-peak hours per city and day of week (5 x 7 x 24) |
| `station_utilization` | 5,010 | Station departure/arrival counts, imbalance ratio, utilization rank and decile |
| `ridership_growth` | 39 | Monthly trip counts with MoM and YoY percent change |
| `rider_behavior_segments` | 20 | Weekday vs. weekend share, peak hour share, avg duration per rider type per city |
| `electrification_trends` | 76 | Monthly share of electric vs. classic vs. docked bikes |
| `seasonal_demand` | 17 | Quarterly trip counts used as a weather proxy |
| `operational_efficiency_metrics` | 5 | Cross-city: avg duration, trips per station, member ratio, electric share |

Full column definitions are in `dbt/models/gold/schema.yml` and the dbt catalog at `ge-docs/dbt-catalog/` in MinIO.

---

## Iceberg Features Used

### Hidden Partitioning

Iceberg computes partition values from a transform on the raw column. No partition column is exposed in the table schema or query predicates.

```python
# bronze.trips: partition by city identity + month bucket of started_at_ts
spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.bronze.trips (
        ride_id STRING,
        started_at_ts TIMESTAMP,
        city STRING,
        ...
    )
    USING iceberg
    PARTITIONED BY (city, months(started_at_ts))
""")

# Spark prunes to Jan 2024 NYC partition without any WHERE on a partition column
spark.table("lakehouse.bronze.trips") \
    .where("city = 'nyc' AND started_at_ts >= '2024-01-01'")
```

### ACID Transactions

Multiple Airflow tasks can write concurrently without corrupt state. The Iceberg REST catalog serializes commits via optimistic concurrency.

```python
# Concurrent appends from 5 parallel pii_fabrication tasks
# Iceberg detects conflict on branch main, retries with exponential backoff
table.append(arrow_table)   # pyiceberg; safe under CommitFailedException retry
```

### Snapshot Isolation

Readers see a consistent snapshot even while writers are committing new data.

```python
# Time-travel: query silver.trips as of a specific snapshot
spark.read \
    .option("snapshot-id", "3821764509137758000") \
    .table("lakehouse.silver.trips")

# Or by timestamp
spark.read \
    .option("as-of-timestamp", "1716768000000") \
    .table("lakehouse.silver.trips")
```

### Incremental Processing via Snapshots

The silver watermark reads the snapshot ID from `ops.silver_manifest` to detect whether silver has changed before recomputing gold.

```python
# ops.gold_manifest keyed on (gold_table, city, silver_snapshot_id)
# Re-run against same silver snapshot: skip the partition, no Spark submit
```

### SCD2 via dbt Snapshots

Station coordinates and names change over time. The `stations_scd2` dbt snapshot captures full history using Iceberg as the underlying store.

```sql
-- dbt/snapshots/stations_scd2.sql
{% snapshot stations_scd2 %}
  {{
    config(
      unique_key='station_sk',
      strategy='check',
      check_cols=['lat', 'lng', 'station_name'],
      invalidate_hard_deletes=True,
    )
  }}
  SELECT * FROM {{ source('silver', 'stations') }}
{% endsnapshot %}
```

`+target_schema: silver` and `+file_format: iceberg` are set under `snapshots.medallion` in `dbt/dbt_project.yml`, so every snapshot inherits them. `dbt-spark` requires an explicit `file_format` under the snapshot tree; the gold model defaults do not propagate.

### Partition Overwrite (Atomic Replacement)

Full scan silver loads overwrite entire city-month partitions atomically. No partial state if the job fails mid-write.

```python
# First run: replace all partitions for this city
clean_to_write.writeTo("lakehouse.silver.trips").overwritePartitions()

# Subsequent runs: append only rows since last watermark
clean_to_write.writeTo("lakehouse.silver.trips").append()
```

### Iceberg Maintenance

A weekly DAG (`iceberg_maintenance`) runs compaction, snapshot expiry, and orphan file removal across all 20 tables.

```python
# spark_jobs/iceberg_maintenance_job.py
spark.sql(f"CALL lakehouse.system.rewrite_data_files(table => '{table}')")
spark.sql(f"CALL lakehouse.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{cutoff}')")
spark.sql(f"CALL lakehouse.system.remove_orphan_files(table => '{table}')")
```

---

## Quality Rules

Quality classification runs inline in PySpark during silver load using `F.when/otherwise` expressions. No Python UDFs; all JVM-only for ARM64 worker compatibility.

### Severity Levels

| Severity | Action | `silver.trips` Outcome |
|----------|--------|-----------------------|
| **Critical** | Row diverted to `silver.trips_quarantine` | Row absent from `silver.trips` |
| **Warning** | Row written; rule name appended to `quality_warnings` | Row present with flag |
| **Info** | Aggregate stat logged to Airflow task log | No per-row effect |

### Critical Rules (quarantine)

| Rule | Condition |
|------|-----------|
| `null_ride_id` | `ride_id IS NULL` |
| `null_started_at` | `started_at IS NULL` |
| `null_ended_at` | `ended_at IS NULL` |
| `started_after_ended` | `started_at > ended_at` |

### Warning Rules (flagged in `quality_warnings`)

| Rule | Condition |
|------|-----------|
| `duration_over_12h` | `trip_duration_minutes > 720` |
| `duration_non_positive` | `trip_duration_minutes <= 0` |
| `invalid_member_casual` | Not in `{member, casual}` |
| `invalid_rideable_type` | Not in `{classic_bike, electric_bike, docked_bike}` |
| `null_start_station_name` | `start_station_name IS NULL` |
| `null_end_station_name` | `end_station_name IS NULL` |

### Great Expectations (advisory)

In addition to the inline PySpark rules, GE 0.18.x runs 11 named expectations on incremental silver loads (skipped on full scan to avoid OOM). Results are uploaded to MinIO as JSON and HTML:

```
ge-docs/validations/{source_system}/{run_id}.json
ge-docs/data_docs/{source_system}/latest.html
```

GE validation is advisory: a failed expectation never blocks the silver write.

### SLOs Tracked in Grafana

| SLI | SLO |
|-----|-----|
| DAG success rate | > 95% |
| GE validation pass rate | > 98% of rows |
| Quarantine rate | < 2% of processed rows |
| Gold layer freshness | Data within 24 hours of last silver success |

---

## dbt Catalog

dbt models power the entire gold layer. After each `dbt run`, the pipeline generates and uploads the catalog to MinIO.

```
ge-docs/dbt-catalog/catalog.json    # column-level docs for all models
ge-docs/dbt-catalog/manifest.json   # DAG lineage, tests, descriptions
```

### Models (`dbt/models/gold/`)

Each model is tagged `gold` and selected via `dbt run --select tag:gold`.

| Model | Source Tables |
|-------|--------------|
| `demand_patterns` | `silver.trips` |
| `station_utilization` | `silver.trips`, `silver.stations` |
| `ridership_growth` | `silver.trips` |
| `rider_behavior_segments` | `silver.trips`, `silver.riders` |
| `electrification_trends` | `silver.trips` |
| `seasonal_demand` | `silver.trips` |
| `operational_efficiency_metrics` | `silver.trips`, `silver.stations`, `silver.riders` |

### Data Tests

33 tests in `dbt/models/gold/schema.yml`: `not_null` on all key columns, `accepted_values` for `city`, `rider_type`, `quarter`, and `unique` on `operational_efficiency_metrics.city`.

### Catalog Routing

dbt-spark `method: session` routes through `spark_catalog`. To resolve `silver.*` and write `gold.*` to the Iceberg REST backend, `spark_catalog` is rebound to `SparkSessionCatalog` of `type=rest` via `PYSPARK_SUBMIT_ARGS` on the BashOperator. See `dags/gold_aggregate.py` for the full `_DBT_ENV` dict.

---

## POC Limitations

The pipeline runs in POC mode with deliberate caps for a single 4 GB Docker worker. These are known constraints, not bugs.

| Area | Limitation | Reason |
|------|-----------|--------|
| **File batching** | Bronze processes at most 20 unloaded files per Spark submit per source (`_MAX_FILES_PER_BATCH=20`) | Step E lifted the prior `[:1]` cap; remaining files get serialized through additional submits via `bronze_writers` pool=1 |
| **citibike_nyc start** | `start_yyyymm=202401` (skips 2020-2023 yearly ZIPs) | Yearly ZIPs contain nested CSVs requiring special handling; legacy snake_case files via Step D normalizer get covered going forward |
| **citibike_jc start** | `start_yyyymm=202401` after Step D normalizer | Pre-2024-04 Title Case schema files now ingested via `dags/ingest/schema_normalizer.py` |
| **Spark resources** | `executor.memory=1500m`, `cores.max=1`, `executor.cores=1` per Spark submit | 4 GB worker; two executors would SIGABRT |
| **shuffle partitions** | 32 | Tuned for single small executor |
| **PII trip frequency** | Hash-uniform within each rider_type range | Step F gives behavior-aware rider_type classification, but Zipf power-law repeat-rider weighting and station-consistency for commuters are still deferred |
| **Iceberg vectorized reader** | Disabled across all Iceberg-reading Spark DAGs (`spark.sql.iceberg.vectorization.enabled=false`) | ARM64 + Iceberg 1.6.0 + Java 11 worker corrupts native heap (`munmap_chunk`), SIGABRT exit 134; long-term fix is library upgrades (Step G) |
| **Alertmanager** | Not wired | Alert rules fire in Prometheus `/alerts` only; no notification routing |
| **GE on full scan** | Skipped | 11 GE count actions on 10M+ row cached DF exhaust 720 MB executor heap, exit 137, death loop |
| **bikes dimension** | One row per `(city, operator, rideable_type)`, 12 total | Public datasets do not expose stable bike IDs |
| **seasonal_demand weather proxy** | Calendar quarter only | No external weather API integration; NOAA/OpenMeteo wiring deferred |

---

## Operator Runbook

### Start the Stack

```bash
cd docker
cp .env.example .env          # fill in credentials
docker compose up -d
```

Wait for all services healthy, then unpause DAGs in Airflow UI at `http://localhost:8080`.

**Important:** start `statsd-exporter` before `airflow-scheduler`. If scheduler started first and StatsD metrics are missing, restart the scheduler container.

### Re-trigger a Layer

```bash
# Re-run silver for one source (Airflow CLI inside container)
docker exec airflow-scheduler airflow dags trigger silver_transform \
  --conf '{"source_system": "citibike_nyc"}'

# Or clear a task in the UI and let the DAG retry from that point
```

### Inspect `ops.*_manifest`

```python
# From any PySpark session or pyiceberg client
from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog("lakehouse", uri="http://localhost:8181")
table = catalog.load_table("ops.silver_manifest")
df = table.scan().to_pandas()
print(df[df["source_system"] == "citibike_nyc"])
```

### Clear a Failed Manifest Entry

If a task failed mid-run and the manifest entry is stuck in `failed` status, delete the row via pyiceberg and re-trigger:

```python
import pyarrow as pa
from pyiceberg.expressions import EqualTo

table = catalog.load_table("ops.bronze_manifest")
# Delete the stuck row so the next run re-processes it
table.delete(EqualTo("source_file", "202401-citibike-tripdata-part1.csv"))
```

### Roll Back via Iceberg Snapshot

```python
# List snapshots for silver.trips
table = catalog.load_table("silver.trips")
for snap in table.history():
    print(snap.snapshot_id, snap.timestamp_ms)

# Roll back to a specific snapshot
table.manage_snapshots().rollback_to_snapshot(snapshot_id=3821764509137758000).commit()
```

### Time-Travel Query

```sql
-- In a PySpark or dbt session
SELECT count(*) FROM lakehouse.silver.trips
VERSION AS OF 3821764509137758000;

-- Or by timestamp
SELECT count(*) FROM lakehouse.silver.trips
TIMESTAMP AS OF '2025-01-15 00:00:00';
```

### Check Grafana Dashboards

- Pipeline SLIs: `http://localhost:3000/d/lakehouse-pipeline`
- Infrastructure health: `http://localhost:3000/d/lakehouse-infra`
- Prometheus alerts: `http://localhost:9090/alerts`

### Run Iceberg Maintenance Manually

```bash
docker exec airflow-scheduler airflow dags trigger iceberg_maintenance
```

Runs compaction, snapshot expiry (older than 7 days), and orphan file removal across all 20 tables. Takes 10-30 minutes on the POC dataset.

---

## Local Setup Requirements

- Docker Desktop with at least 6 GB RAM allocated (8 GB recommended)
- 20 GB free disk space for MinIO data and Iceberg files
- ARM64 (Apple Silicon) or x86-64; tested on macOS with Docker Desktop

### Key Ports

| Service | Port |
|---------|------|
| MinIO console | 9001 |
| MinIO S3 API | 9000 |
| Airflow UI | 8080 |
| Spark master UI | 8081 |
| Grafana | 3000 |
| Prometheus | 9090 |
| Iceberg REST | 8181 |
| manifest-exporter metrics | 9103 |
