# Capacity Estimate

## 1. Measured footprint ratios

Ratios were measured on one full day (2025-07-16, 24 hourly files, 3,765,434 events, 1.97 GB compressed). Parquet files were written with 100,000-row row groups. Silver tables are sorted by `repo_id`, `created_at`, or by `event_type`, `created_at` for the shared event table.

| Representation | Size (MB) | Ratio vs raw `.json.gz` |
|---|---|---|
| Raw `.json.gz` | 1,974 | 1.000 |
| Uncompressed JSON | 14,722 | 7.459 |
| Envelope + full payload as JSON text, Parquet snappy | 3,194 | 1.618 |
| Envelope + full payload as JSON text, Parquet zstd | 1,369 | 0.694 |
| `silver.events` (envelope only), zstd | 97.3 | 0.049 |
| `silver.push_events`, zstd | 138.1 | 0.070 |
| `silver.pull_request_events`, zstd | 10.3 | 0.005 |
| `silver.ref_events`, zstd | 8.4 | 0.004 |
| other per-family silver tables, zstd | 12.1 | 0.006 |
| **All silver tables** | **266.0** | **0.135** |

**Observations**
- Keeping the full payload as text in a columnar file saves only 31 % compared with gzip JSON. Text compresses about as well under either codec, and the columnar layout gives no projection benefit inside one text column.
- Projecting payloads into typed columns and replacing free text with lengths and extracted references shrinks the data 7.4× relative to gzip JSON and 55× relative to uncompressed JSON.
- `silver.push_events` is the largest silver table, despite having few columns. Its 40-character hexadecimal SHA columns are effectively incompressible.

**Consequence for layer design.** A lossless columnar copy of the full payload would add about 31 GB for the selected dataset with little analytical benefit, because the raw layer is already lossless. Curated tables are therefore built directly from raw archives. A payload-as-text table is materialised only for a one-week subset, as a storage-format experiment configuration.

## 2. Storage requirements (selected dataset: 552 files, 44.6 GB compressed)

| Item | Estimate (GB) | Lifetime |
|---|---|---|
| Raw archives | 44.6 | permanent |
| Silver tables (baseline layout L1) | 6.0 | permanent |
| `silver.events` in alternative layouts L2 and L3 | 2.2 | experiment |
| Gold tables | ≤ 2.0 | permanent |
| Iceberg metadata and snapshots | ≤ 0.5 | permanent (snapshots expired) |
| Payload-as-text table, one-week subset | 2.4 | experiment |
| Uncompressed JSON, two-day subset (12 files) | 7.0 | experiment |
| Plain Parquet copy of silver (no table format) | 6.0 | experiment |
| Spark shuffle and spill scratch (peak) | 10.0 | transient |
| Container images (Spark, Trino, Superset, SeaweedFS, PostgreSQL, k3s) | 6.0 | permanent |
| **Total peak** | **≈ 87** | |
| **Total permanent** | **≈ 59** | |

## 3. Compute and memory

The Kubernetes nodes run on one host, with 12 CPUs and 12 GB RAM assigned to them. Components run in two modes so that peak memory stays within the limit.

| Component | Memory request (GB) | Processing mode | Serving mode |
|---|---|---|---|
| Kubernetes control plane and node agents | 1.0 | ✓ | ✓ |
| Object storage | 1.0 | ✓ | ✓ |
| PostgreSQL (catalog, manifest, dashboard metadata) | 0.5 | ✓ | ✓ |
| Spark driver | 1.4 | ✓ | — |
| Spark executors (3 × 2.3) | 6.9 | ✓ | — |
| Trino coordinator + 1 worker (limits 2 + 3.25) | 5.25 | — | ✓ |
| Superset (limit) | 1.25 | — | ✓ |
| **Total** | | **10.8** | **9.0** |

In query-benchmark mode Superset is stopped and Trino runs 2 workers (8.5 GB instead of 5.25 GB and 1.25 GB): 11.0 GB.

## 4. Processing time estimates

| Step | Basis | Estimate |
|---|---|---|
| Download 552 files | 8 MB/s measured with 8 parallel transfers | ≈ 95 min |
| Parse raw → silver | single-node DuckDB on 4 threads: 1.97 GB raw parsed and written in about 60 s; Spark with 8 cores assumed to achieve the same order of magnitude | ≈ 25–45 min |
| Gold aggregations | silver is about 6 GB | minutes per job |

## 5. Estimates compared with measurements

| Item | Estimate | Measured |
|---|---|---|
| Raw archives | 44.6 GB | 44.56 GB |
| Silver tables (layout L1) | 6.0 GB | 6.4 GB |
| Gold tables | ≤ 2.0 GB | 1.43 GB |
| Download of 552 files | ≈ 95 min | ≈ 146 min with 16 workers, limited by the source bandwidth |
| Parse raw → silver | ≈ 25–45 min | 64 min with 3 executors |
| Gold aggregations | minutes per job | 13–15 min for all 15 tables |

The storage estimates held within 7 % or were conservative. Processing and download took longer than estimated.

The estimate and the comparison above cover July–September 2025. With June 2025 added, the raw archives occupy 58.66 GB, the silver tables 8.3 GB and the gold tables 1.91 GB.
