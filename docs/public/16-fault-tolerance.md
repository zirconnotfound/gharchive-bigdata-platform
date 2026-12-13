# Fault Tolerance Experiment (E5)

Five component failures were injected while work was in progress: an executor pod, a Kubernetes node, a Spark driver, a Trino worker and a downloader pod. Spark recovered from the executor and node losses within the running application. The driver and Trino worker losses ended the running work, and a new submission returned the reference result. The downloader loss was recovered by a new Job after the work lease expired, without a duplicate object.

## 1. Environment and method

The k3d cluster had one server node and three agent nodes on one physical host, with 12 CPUs and 12 GB RAM assigned to the cluster.

| Workload | Input | Configuration | Reference result |
|---|---|---|---|
| W-AGG: weekly repository activity, exact distinct contributors, growth score | curated tables, 1 July – 30 September 2025 | 3 executors × 2 vCPU | 19,915,156 rows, fingerprint `19176192364411936467641` |
| W-PARSE: raw archives to curated tables | 48 archives, 7–14 July 2025 | 3 executors × 2 vCPU | 7,382,525 rows, fingerprint `747f5f2475c05b65` |
| Q2 on Trino: top 100 repositories by distinct human contributors | curated tables, 1 July – 30 September 2025 | 2 workers | 100 rows, fingerprint `8363a4ae3abcb0c0` |
| Downloader | one hourly archive | one worker, 60 s work lease | one object version with matching SHA-256 |

A result is correct when its row count and order-independent fingerprint equal the reference. Spark progress, failed tasks and stages were read from the driver REST API. Each scenario has one accepted run.

A run is accepted only if the fault was injected and observed. Runs in which no fault took place are not counted: one F1 attempt ended before injection because the Spark UI was not ready, one F2 attempt had no eligible node to stop, one F4 attempt stopped while Trino was still starting, and two F5 attempts failed because of the configuration of the test object store.

## 2. Results

| Scenario | Injected fault | Recovery | Result |
|---|---|---|---|
| F1 | Executor pod deleted at 60 of 92 shuffle-map tasks | Lost map tasks recomputed in the same stage attempt. Replacement executor active 17.9 s after the delete request | Equal to reference |
| F2 | Agent node (`k3d-bdsp-agent-2`) stopped at 60 of 92 shuffle-map tasks | Executor removed after its heartbeat timeout. Two surviving executors finished the work | Equal to reference |
| F3 | Spark driver deleted during an Iceberg write of the second batch | Application failed. A new W-PARSE run completed over the existing tables | Equal to reference |
| F4 | Trino worker deleted at 52 of 139 splits | Query failed. Resubmission succeeded after two workers were active | Equal to reference |
| F5 | Downloader suspended after 9 MiB of an archive | A new Job claimed the expired lease and completed the file | One object version |

| Scenario | Duration with the fault | Comparison run | Failed task attempts | Failed stages |
|---|---:|---:|---:|---:|
| F1 | 150.3 s | 142.6 s (W-AGG, same session, no fault) | 26 | 0 |
| F2 | 261.7 s | 142.6 s (same run as above) | 23 | 0 |
| F3, second run | 492.0 s | not measured in the same session | 0 | 0 |
| F4, failed query / resubmission | 69.8 s / 14.5 s | 23.4 s (same session, first query, no warm-up) | — | — |

## 3. Scenario details

### F1 — executor loss

Executor 3 was deleted while the first shuffle-map stage was running. The harness saw the executor removed about 6 s later, and executor 4 became active 17.9 s after the delete request. The shuffle output written by the lost executor was no longer available, so Spark resubmitted 24 completed map tasks and continued in stage attempt 0. Shuffle writes rose from 3.42 GB without a fault to 3.81 GB.

### F2 — node loss

Stopping the node did not close the executor connection cleanly. The driver removed executor 1 when 141,884 ms had passed since its last heartbeat, against a configured timeout of 120,000 ms. The harness saw the executor inactive 136 s after the stop request. Spark resubmitted 21 completed map tasks. No replacement executor started during the run. After the node was started again it returned to `Ready` in about 7 s.

For this run the driver was placed on a different node from the stopped one, and the cluster metrics service was moved so that the stopped node hosted no system pod.

### F3 — driver loss during a write

The driver was deleted while the second batch was being written to the event table, the first of the tables written by a batch. A separate application then read each of the 11 tables: every table held exactly the rows of its latest committed snapshot, and the event table showed 1,886,685 rows for 7–8 July, which is the first batch only. No partially written data was visible.

Iceberg commits are atomic per table. A batch writes its tables in separate commits, so an interruption between two commits can leave tables of one batch at different points. The write is repeatable: the second run overwrote the same day partitions and produced 7,382,525 rows with the reference fingerprint. Data files written but never committed are not referenced by any snapshot.

### F4 — Trino worker loss

Trino does not retry the tasks of a failed worker in this configuration. The query ended with `TOO_MANY_REQUESTS_FAILED` after the coordinator had retried the task status requests for about 60 s, which accounts for most of the 69.8 s. Kubernetes created a replacement pod, and the resubmitted query returned the reference result.

### F5 — downloader loss

The ingestion manifest kept the row in state `downloading` and the bucket held no object version while the pod was stopped. The lease expired 59 s after the suspend request, and recovery was confirmed 14 s later. The stored object is a 73,766,731-byte gzip archive with 143,172 events. Its SHA-256, computed again from the stored bytes, matches the manifest and the object metadata. A further Job processed no rows, and the bucket still held the same single version. The scenario used a dedicated object store and manifest schema; the manifest of the main dataset held 552 rows before and after.

## 4. Interpretation

- **Loss of computation is repaired inside the application.** Executors hold only intermediate state, so lineage is enough to recompute it. The cost depends on how much shuffle output had been produced.
- **Failure detection can cost more than recomputation.** A deleted pod was noticed in seconds, while a stopped node was noticed only after the 120 s heartbeat timeout.
- **Loss of the coordinating process ends the work.** Neither the Spark driver nor a Trino query resumed. Safety comes from atomic table commits and read-only queries, and recovery is a resubmission.
- **Ingestion recovers from state outside the pod.** The lease in the manifest returns unfinished work, and the checksum record prevents a second upload.

## 5. Limits

- All nodes share one physical host. Stopping a node removes compute capacity but does not model a network partition or disk loss.
- Storage services run as single instances on the server node and were not failed.
- Each scenario has one accepted run. Three W-AGG runs of the same session with no injected fault took 89.5 s, 110.6 s and 142.6 s, a wider spread than the F1 difference of 7.7 s. The durations describe individual runs and do not measure recovery overhead.
