# Architecture Decision Records

This file captures the major design decisions behind `medallion-on-two-wheels`. Each entry follows a lightweight ADR format: context, alternatives considered (with explicit pros/cons), the decision, consequences (positive and negative), and a "revisit if" trigger that would justify reopening the call.

These are project-level decisions, not micro-implementation choices. For task-level history, see `PLAN.md`. For runtime caveats, see `CLAUDE.md` "Environment Gotchas".

---

## ADR-001: Iceberg over Delta Lake and Hudi

**Status:** Accepted
**Date:** 2025-12

### Context
The project needs an open table format on top of MinIO that supports ACID writes, schema evolution, hidden partitioning, time travel, and a vendor-neutral catalog. The catalog choice in particular drives whether the lake can be queried by a second engine later (Trino, Flink, DuckDB).

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Apache Iceberg | Vendor-neutral REST catalog, hidden partitioning, snapshot semantics map cleanly onto `ops.*_manifest` design, strong PyIceberg client | Smaller mature-tooling ecosystem than Delta in 2025; some compaction tuning required | Chosen |
| Delta Lake | Mature, deep Spark integration, well-documented | Catalog story tied to Unity Catalog (Databricks coupling); open-source DeltaLog is filesystem-only, no first-class REST catalog; OPTIMIZE Z-ordering useful but not needed here | Rejected |
| Apache Hudi | Strong upsert/merge-on-read story for streaming CDC | Smaller community, more operational complexity (timeline service, compaction modes), upsert focus does not match append-mostly workload | Rejected |

### Decision
Use Apache Iceberg with `tabulario/iceberg-rest` as the catalog and Iceberg Spark runtime jars baked into the Spark/Airflow images.

### Consequences
**Positive:**
- Snapshot IDs in `ops.gold_manifest` (silver_snapshot_id key) give cheap "did silver actually change?" idempotency.
- Hidden partitioning on `(city, months(started_at))` lets analysts write `WHERE started_at >= '2024-01-01'` without breaking pruning.
- Catalog-level swap to a different engine (Trino) is an operational change, not a data migration.

**Negative / Trade-offs accepted:**
- Vectorized Parquet reader corrupts native heap on ARM64 + Java 11 worker (see `CLAUDE.md`); have to disable across every Iceberg-reading Spark DAG.
- PyIceberg client API still moves between minor versions (0.7 → 0.9 audit, see PLAN.md Step G1).

### Revisit if
- Iceberg REST catalog implementations stagnate while Delta UniForm or a similar open Delta catalog matures.
- Workload shifts to streaming CDC where Hudi's merge-on-read becomes load-bearing.

---

## ADR-002: Manifest-based idempotency over MERGE/upsert

**Status:** Accepted
**Date:** 2025-12

### Context
Every layer (ingest, bronze, silver, pii, gold) must be safely re-runnable. Either the data itself encodes "already processed" (via primary keys + MERGE), or a separate metadata table records what work has been done. The choice ripples into how the pipeline recovers from partial failures.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Five `ops.*_manifest` Iceberg tables, one per layer | Idempotency check is a cheap point-lookup before any Spark submit; failed entries are visible and editable; row counts double as observability source for Prometheus | Extra tables to seed and maintain; manifest schema evolves separately from data schema | Chosen |
| Idempotency baked into data via `MERGE INTO` on natural keys | No extra tables; standard SQL pattern | Expensive at 25M+ rows (full-table scan per MERGE); requires globally unique keys per layer; rerun semantics get tangled with late-arriving data | Rejected |
| Airflow XCom + task state | No extra tables; native to Airflow | XCom not durable across DAG clears; state lost when scheduler DB is reset; cannot drive the manifest-exporter Prometheus metrics | Rejected |

### Decision
Each layer writes a row to `ops.{ingestion,bronze,pii,silver,gold}_manifest` as it completes a unit of work. DAG tasks check the manifest before submitting Spark; the custom `manifest-exporter` polls the same tables for observability.

### Consequences
**Positive:**
- Re-running a DAG is a no-op for already-processed work (Spark submit skipped entirely, not just short-circuited inside the job).
- `manifest-exporter` reuses these tables for `lakehouse_manifest_rows`, `lakehouse_manifest_last_success_timestamp_seconds`, etc.
- Failed entries are visible (`status=failed`) and recoverable by deleting the row via PyIceberg.

**Negative / Trade-offs accepted:**
- Five extra tables to keep in sync as schemas evolve.
- Stuck `failed` rows from prior runs require manual deletion (see Operator Runbook). PyIceberg row delete is the documented escape hatch.
- Manifest rows themselves can hit `CommitFailedException` under parallel writers; mitigated with exponential backoff in `dags/ingest/manifest.py`.

### Revisit if
- A future engine adds cheap, scalable MERGE semantics (e.g. Iceberg row-level deletes mature enough that MERGE is competitive at 100M+ rows).
- The `ops.*_manifest` schema starts requiring frequent migrations.

---

## ADR-003: Five DAGs chained via TriggerDagRunOperator vs single DAG

**Status:** Accepted
**Date:** 2025-12

### Context
The full pipeline (ingest → bronze → pii → silver → gold) could be one large DAG or five DAGs that trigger each other. Each layer has different SLAs (ingest depends on external HTTPS pulls, silver is the heaviest compute, gold is fast SQL), different retry semantics, and different blast radii on failure.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Five DAGs chained via `TriggerDagRunOperator` on `ALL_DONE` | Per-layer retries, schedules, and pools; failure of one layer does not invalidate the others' run history; layers can be triggered independently for backfill | More moving parts; cross-DAG dependencies less visible than intra-DAG ones | Chosen |
| Single monolithic DAG with all tasks | Single source of truth; visual lineage trivially clear in Airflow graph view | Retry of one task forces the entire DAG context to re-evaluate; pool semantics harder to scope per layer; clear of one task can mask layer-level state | Rejected |
| Airflow Datasets (2.4+) for data-aware scheduling | Modern Airflow-native pattern; declarative dependency on dataset URIs | Iceberg table URIs are not first-class Datasets; would have to wrap manifest table as a synthetic Dataset; immature relative to TriggerDagRunOperator | Rejected (deferred for migration) |

### Decision
Five DAGs (`ingest_raw`, `bronze_load`, `pii_fabrication`, `silver_transform`, `gold_aggregate`), each triggers the next via `TriggerDagRunOperator(trigger_rule="all_done")`. Maintenance DAG (`iceberg_maintenance`) runs on its own weekly schedule, no trigger chain.

### Consequences
**Positive:**
- `bronze_writers` Airflow pool (size=1) serializes Spark submits across all DAGs without needing a global lock inside one DAG.
- Layer-specific retries: ingest retries=0 (idempotent at file level via manifest), silver retries default (Spark transient failures).
- Re-trigger one layer for one source via `--conf '{"source_system": "..."}'` without touching upstream layers.

**Negative / Trade-offs accepted:**
- Cross-DAG state is not visible in a single Airflow graph view; have to read PLAN.md / README Pipeline Flow diagram.
- `ALL_DONE` (vs `ALL_SUCCESS`) trigger means downstream layer fires even if upstream had partial failures; manifest gating inside each DAG handles re-run safely.

### Revisit if
- Airflow Datasets gain first-class Iceberg snapshot support, making data-aware scheduling cheaper to wire than `TriggerDagRunOperator` chains.

---

## ADR-004: PySpark over DuckDB / Polars for the 25M-row POC

**Status:** Accepted
**Date:** 2025-12

### Context
At 25M rows on a single Docker host, DuckDB or Polars would outperform Spark by a wide margin. The project is sized for that POC scale today but was designed against a 120-150M-row target across the full 2020-2026 window, plus an additional 50-70M pre-2020 rows in the Future Improvements section.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| PySpark 4.0 (with Iceberg Spark runtime) | Native Iceberg read/write, distributed compute, works at the 150M+ target without architectural change | High overhead at 25M scale (cold start + JVM tax); needs careful executor sizing on a 4 GB worker | Chosen |
| DuckDB | Faster at 25M than Spark; trivial single-node setup; new Iceberg reader is improving | Not a writer for Iceberg in 2025; would need a separate Spark/PyIceberg path for writes; does not horizontally scale beyond one machine | Rejected |
| Polars | Fast columnar engine; great Python ergonomics | Iceberg integration immature; no distributed runtime; same write-path problem as DuckDB | Rejected |

### Decision
Standardize on PySpark for all bronze/silver/gold compute and dbt-spark (session method) for SQL transforms in gold. Tune executor caps for the 4 GB worker (see `CLAUDE.md` "Spark worker container memory math").

### Consequences
**Positive:**
- Same code path scales from 25M POC to 150M+ target without rewrite.
- Single engine across batch layers (no impedance mismatch between DuckDB read and Spark write).
- dbt-spark reuses the same SparkSession config and Iceberg catalog binding.

**Negative / Trade-offs accepted:**
- Spark cold start dominates at small scale; bronze processes up to 20 files per submit to amortize this (see POC Limitations).
- 4 GB worker forces single-executor configs (`executor.memory=1500m`, `cores.max=1`) that would be silly at production scale.
- Worker `/opt/spark/work` bloat needs cleanup flags (PLAN.md Step H Problem 2).

### Revisit if
- The project pivots to a strictly single-node deployment with no growth target, in which case DuckDB plus a thin Iceberg-write shim becomes attractive.

---

## ADR-005: Two-tier quality (inline PySpark blocks, GE advises)

**Status:** Accepted
**Date:** 2026-01

### Context
The project needs a hard quality gate (rows that fail critical rules must not enter `silver.trips`) and external-stakeholder-readable quality reports (HTML data docs). A single tool that does both well at this scale on this hardware does not exist.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Inline PySpark `when/otherwise` rules as gate, GE 0.18 as advisory | Gate runs as one Spark plan with `cache()`; GE adds named expectations and HTML data docs without sitting on the critical path; failures in GE never block silver write | Two tools, two rule definitions to keep in sync (mitigated: the lists are short and rarely change) | Chosen |
| GE-only gate | Single source of truth for rules; declarative; standard in DE | 11 GE count actions on a cached 10M+ row DataFrame exhaust the 720 MB executor heap (exit 137), Spark respawns into a death loop; documented in `CLAUDE.md` "GE OOM death loop on full scan" | Rejected |
| Inline-only (no GE) | Cheap, JVM-resident, no OOM risk | No HTML data docs; non-engineer stakeholders cannot read the quality state; loses the "expectation suite" vocabulary | Rejected |

### Decision
Inline PySpark `when/otherwise` rules in `spark_jobs/silver_load_job.py` are the gate; rows failing critical rules divert to `silver.trips_quarantine`. GE 0.18 wraps the same cached DataFrame after counts are collected, runs 11 named expectations, and uploads JSON + HTML to `ge-docs/` in MinIO. GE is skipped on full-scan runs (when `last_ingestion_ts is None`) to avoid OOM.

### Consequences
**Positive:**
- Gate is fast, in-plan, and backed by the four critical rules listed in the Quality Rules table.
- GE produces stakeholder-readable HTML data docs at `ge-docs/data_docs/{source}/latest.html`.
- A failing GE expectation never crashes the silver load (wrapped in try/except).

**Negative / Trade-offs accepted:**
- Two rule definitions (PySpark and GE) to keep aligned; the lists are small and stable, so drift is manageable.
- GE skipped on full-scan runs, so the very first load per source has no GE report (incremental runs do).

### Revisit if
- Library upgrades (PLAN.md Step G) lift the executor heap ceiling enough that GE can run on the full cached DataFrame without OOM.
- A third tool (Soda Core, dbt tests at silver) replaces both with comparable HTML output.

---

## ADR-006: Hash-based surrogate keys over sequence IDs

**Status:** Accepted
**Date:** 2026-01

### Context
Silver dimensions (`stations`, `bikes`, `operators`) and the rider join (`rider_sk` on `silver.trips`) need stable surrogate keys. The keys are computed from many parallel Spark tasks across multiple sources and DAG runs.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| `abs(hash(city || source_id))` (and similar) | Deterministic; computable in parallel with no coordinator; idempotent across DAG re-runs; pure JVM expression (no Python UDF, no PYTHON_VERSION_MISMATCH risk) | Theoretical 64-bit hash collision; collisions possible if natural key changes | Chosen |
| Sequence IDs (e.g. `monotonically_increasing_id` or REST-coordinated counter) | Compact, predictable | Requires a shuffle or central coordinator; values change across runs (breaks idempotency on `ops.gold_manifest`); coordinator becomes single point of failure | Rejected |
| Source natural keys (e.g. raw `start_station_id`) directly | Zero compute | `start_station_id` namespaces collide across operators (NYC station "001" vs Chicago station "001"); same id may be reused over time | Rejected |

### Decision
Surrogate keys are hash-derived: `station_sk = abs(hash(city || source_station_id))`, `bike_sk = abs(hash(city || operator || rideable_type))`, `rider_sk = sk_offset(city) + pmod(hash(ride_id), pool_size(city))`, `operator_sk` is a 1-based static index (5 known operators). All computation is JVM-only (`F.hash`, `F.pmod`, `F.abs`).

### Consequences
**Positive:**
- Re-running silver/pii from scratch yields identical SKs, so `ops.gold_manifest` snapshot-id idempotency works.
- No coordinator, no shuffle, no Python UDFs (avoids the PYTHON_VERSION_MISMATCH trap documented in `CLAUDE.md`).
- Joins across silver tables are pure hash equality on BIGINT columns.

**Negative / Trade-offs accepted:**
- 64-bit hash collisions are theoretically possible; at 5,010 stations and 4,950 riders, the probability is negligible (well under 1 in 10^10).
- Hash-uniform `rider_sk` assignment within `rider_type` does not match a real Zipf "few heavy users do most trips" distribution; called out in POC Limitations and addressed partially by Step F.

### Revisit if
- A natural collision is observed (count of distinct keys < count of distinct natural-key tuples on a real run).
- The rider model needs Zipf weighting that breaks the hash-uniform assumption (Step F follow-on).

---

## ADR-007: Quarantine table over silent drop or hard fail

**Status:** Accepted
**Date:** 2026-01

### Context
Bronze rows that fail a critical quality rule (`null_ride_id`, `null_started_at`, `null_ended_at`, `started_after_ended`) cannot enter `silver.trips`. There are three plausible things to do with them: drop, fail the pipeline, or quarantine.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Divert to `silver.trips_quarantine` with `failure_reasons` array | Bad rows preserved with audit trail; `quarantine_rate` becomes a Prometheus SLO; recoverable if a rule was wrong | Extra table to maintain; ~17.7K rows of dead weight in POC | Chosen |
| Silent drop (filter out, do not record) | Simplest; no extra table | No audit trail, no SLO signal, no recovery path if a rule is wrong | Rejected |
| Hard fail the silver job on any critical-rule violation | Forces upstream investigation immediately | One bad row blocks the pipeline for the whole source; no clean way to keep the other 99.99% of rows flowing while fixing the bad ones | Rejected |

### Decision
Critical-rule failures divert to `silver.trips_quarantine` (partitioned by `(city, months(ingestion_timestamp))`) with a `failure_reasons` array. Quarantine rate is a Grafana SLI with a < 2% SLO. Quarantined rows can be re-classified and inserted into `silver.trips` later if the rule was wrong.

### Consequences
**Positive:**
- Pipeline keeps flowing under partial data corruption.
- Audit trail for compliance / debugging ("show me every row we dropped, with reason").
- `quarantine_rate` SLO surfaces silent data-quality regressions.

**Negative / Trade-offs accepted:**
- Extra table, extra partition, extra observability metric.
- "Silent" success state if quarantine fills up but stays under the SLO threshold; mitigated by the Prometheus alert rule.

### Revisit if
- Quarantine rate stays at 0% across all sources for a long window (gate could become hard-fail).
- A regulatory regime requires explicit row-drop logging that quarantine does not satisfy.

---

## ADR-008: Hidden partitioning on (city, months(started_at_ts))

**Status:** Accepted
**Date:** 2025-12

### Context
`bronze.trips` and `silver.trips` are queried predominantly by analysts asking time-bounded, city-bounded questions ("NYC trips in March 2024"). Iceberg supports both hidden partitioning (transform applied internally to a real column) and explicit partition columns (analysts must reference them in WHERE clauses).

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| `PARTITIONED BY (city, months(started_at_ts))` (hidden) | Pruning works on `WHERE city='nyc' AND started_at_ts >= '2024-01-01'` without analysts knowing about partition columns; cannot be broken by a bad query | Late-arriving data spreads across older partitions on incremental writes (mitigated by silver `overwritePartitions()` on full scan, append on incremental) | Chosen |
| Partition by `ingestion_timestamp` (when the file landed) | Clean append behavior; new data always lands in the newest partition | Analysts asking "trips in March 2024" would scan the entire table because their predicate does not match the partition column | Rejected |
| Explicit partition column `partition_month` plus DDL guidance | Most compatible with non-Iceberg engines | Analysts can break pruning by querying `started_at` instead of `partition_month`; doc burden | Rejected |

### Decision
Use hidden partitioning: `(city, months(started_at_ts))` on bronze and silver `trips`; `(city, months(ingestion_timestamp))` on `silver.trips_quarantine`; `identity(city)` on every gold table. Analysts always write predicates against the natural columns.

### Consequences
**Positive:**
- Pruning is automatic; analysts never see the partition transform.
- City-scoped gold tables (`identity(city)`) make per-city refresh a one-partition overwrite.
- The "see [Iceberg Features Used] Hidden Partitioning" section in README has a concrete example.

**Negative / Trade-offs accepted:**
- Late-arriving data (e.g. a re-ingest of an old month) spreads writes across many old partitions on incremental append; full-scan path uses `overwritePartitions()` to keep them clean.
- Partition layout is harder to inspect than an explicit partition column (have to use Iceberg metadata tables).

### Revisit if
- A second engine that does not understand Iceberg hidden partitioning becomes a primary consumer of these tables.

---

## ADR-009: SCD2 on stations via dbt snapshot

**Status:** Accepted
**Date:** 2026-02

### Context
Bike-share stations physically relocate over the 6-year data window (kiosks moved across the street, renamed, replaced with a different docking system). `silver.stations` keeps only the latest observation per `station_sk` (via `max_by` on observation timestamp). Historical analytics that ask "what was station X's location in 2021?" need the full timeline.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| dbt snapshot with `strategy='check'` on `lat`, `lng`, `station_name` | Standard dbt pattern; backed by Iceberg; automatic `dbt_valid_from` / `dbt_valid_to` columns; rerun-safe | Extra storage; gold queries that want point-in-time lat/lng must join on time range | Chosen |
| Current-only `silver.stations` (no history) | Simplest; one row per station; cheap joins | Loses historical accuracy; "station X in 2021" returns the 2026 location | Rejected |
| SCD3 (one column per historical version) | Cheap join; one row per station | Limited history depth (have to pick N versions ahead of time); awkward when the change is unbounded | Rejected |

### Decision
`dbt/snapshots/stations_scd2.sql` runs after `silver.stations` is built, via a BashOperator step in `silver_transform`. Snapshot lives in `silver.stations_scd2` with `unique_key='station_sk'`, `strategy='check'`, `check_cols=['lat', 'lng', 'station_name']`, `invalidate_hard_deletes=True`. dbt project sets `+target_schema: silver` and `+file_format: iceberg` under `snapshots.medallion`.

### Consequences
**Positive:**
- Full station history available for point-in-time queries.
- dbt handles the SCD2 mechanics (no hand-rolled MERGE).
- `silver.stations` stays small and current for the common-case join.

**Negative / Trade-offs accepted:**
- Extra storage proportional to station change frequency (low in practice).
- Gold models that need historical location must explicitly join on `dbt_valid_from <= started_at < dbt_valid_to`; current gold models use the current `silver.stations` only.

### Revisit if
- Stations change so frequently that the snapshot table outgrows `silver.trips` (unlikely).
- A different dimension (e.g. operator pricing tiers) becomes the dominant SCD2 use case and warrants a generalized pattern.

---

## ADR-010: Faker PII over real PII or empty PII

**Status:** Accepted
**Date:** 2026-01

### Context
Bike-share datasets contain no rider PII (member/casual flag only). Several gold models (`rider_behavior_segments`, `operational_efficiency_metrics`) want to slice by rider attributes that the raw data does not expose. The project needs rider-level analytics without acquiring real PII.

### Alternatives Considered
| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Faker-generated `silver.riders` (4,950 rows) joined to trips via deterministic hash on `ride_id` | No privacy / compliance risk; reproducible across runs; supports all rider-level analytics | Distribution does not match real users (hash-uniform within rider_type instead of Zipf); fabricated, so any insight has to be qualified | Chosen |
| Acquire real PII via a partnership with one operator | Real distributions, real insights | Privacy and compliance overhead; cannot publish the project; out of scope for a portfolio POC | Rejected |
| Drop the rider dimension entirely; gold models work on `member_casual` only | Simplest; fewest moving parts | Loses `rider_behavior_segments`, the four-segment rider analytics, and any rider-tier slicing in `operational_efficiency_metrics` | Rejected |

### Decision
`pii_fabrication` DAG generates `silver.riders` using Faker (`en_US`), per-city pool sizes (NYC 3000, JC 150, Chicago 800, DC 600, SF 400) and per-city `rider_type` mix (commuter / tourist / casual / fitness at 40 / 35 / 15 / 10 percent). Each trip gets a `rider_sk` via deterministic arithmetic: `sk_offset(city) + pmod(hash(ride_id), pool_size(city))`. Within each city pool, `rider_sk` ranges are allocated contiguously per `rider_type` so the rider-type lookup is a JVM-only arithmetic check.

### Consequences
**Positive:**
- All rider-level analytics work without privacy risk.
- Fabrication is deterministic, so re-runs produce identical `silver.riders` and identical `rider_sk` assignments.
- Pure JVM expression keeps the assignment Spark job inside the ARM64 / Python 3.8 worker constraint (no PYTHON_VERSION_MISMATCH).

**Negative / Trade-offs accepted:**
- Hash-uniform-within-rider_type assignment does not match a real Zipf "few heavy users dominate trips" distribution; see "PII trip frequency" in POC Limitations and the deferred Zipf work in PLAN.md Step F.
- Behavior signals in `gold.rider_behavior_segments` are weaker than they would be on real data (uniform weekday/peak ratios in the POC).

### Revisit if
- A real-PII partnership becomes available with appropriate compliance scaffolding.
- Step F evolves into a Zipf-weighted assignment that needs broadcast joins (which in turn depend on Spark 4.x worker Python alignment, PLAN.md Step G4).
