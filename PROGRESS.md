# Progress log

Newest first. Each decision says what it gives and what it costs.

## 2026-12-04: the pipeline runs on the cluster; main merged

- **Merged `origin/main` into `ai`:** Mathias Yde's `services/frontend` (Vite + React + shadcn), `services/backend` (FastAPI WebSocket) and a root `justfile`. No conflicts.
- **Decided: Mathias Yde's frontend (`services/frontend`) is the dashboard to use.** It replaces the static page in `jobs/dashboard/static/index.html` (Architecture.md 4.11).
  - **Not finished, so don't deploy it yet:** it's still the Vite starter page, and `services/backend` only sends random sensor readings. `jobs/dashboard`'s backend (Kafka + Cassandra → WebSocket) stays the working one until the frontend is wired to it.
  - Watch out: the root `justfile`'s `apply` runs `kubectl apply --recursive -f services/`, which would also pick up the frontend's `package.json` and `tsconfig*.json`. Don't use it to deploy until that's changed.

### The pipeline runs on the cluster
- **Removed the Helm Kafka** (Bitnami chart, installed 2026-11-25, no topics, 24 MB of metadata): it owned the `kafka` Service our manifests also define. Deployed ours instead (`services/deploy.sh data`): 3 KRaft brokers, the Schema Registry, the topics, Cassandra (3 nodes) with its schema. The root disk is no longer full (32 GB free).
- **Batch on the cluster** (`deploy.sh train`): 109 races standardized (1 quarantined), curated, model v1 trained. Held-out 2025: recall 0.85 at the baseline's precision vs 0.62 for the baseline; area under the precision-recall curve 0.32; the same as on the laptop.
- **Stream jobs 0–2 running** as Deployments, each with its own executor pods.
- **Replay on the cluster:** `services/replay/replay.sh` (new: a Job running emulator | Ingest; the race folder is copied in, because HDFS has no telemetry). São Paulo 2024 at 10x from the race start: 1,179,554 messages, 0 failed. Every one of the 1,134 laps got a recommendation; Cassandra holds 1,237 recommendations and 7 alerts (rain ×2, VSC, SC ×2, red flag, pit exit closed).
- **Latency, lap → recommendation in Kafka (`jobs/f1pit/tools/latency.py`, new): median 2.4–2.7 s, p95 about 4 s. Misses the 2 s target**, which the laptop met (1.2 s). Per micro-batch: job 0 0.66 s, job 2 1.2 s (p90 2.0 s). Explained by the experiment below.
- **Driver restart mid-race:** applying the fix below restarted all three drivers during the replay. They resumed from their checkpoints and every lap was still recommended; laps during the restart waited about 40 s.

### Job 2 latency experiment: more cores
- Hypothesis: job 2's two Cassandra store queries run in the same application and read 6 + 3 Kafka partitions every second; the store-recommendations batch alone took 1.3–1.4 s for about 7 rows, so on 2 single-core executors the main query's tasks waited behind it. The laptop's 1.2 s was measured before the store queries existed.
- Change: job 2's executors 2 × 1 core → 2 × 4 cores (memory overhead 2 GB for the extra Python workers). Then the same replay again (São Paulo 2024, 10x, from the race start).

| Lap → recommendation | 2 × 1 core | 2 × 4 cores |
|---|---|---|
| Median | ~2.5 s | 1.71 s |
| p95 | ~4 s | 2.30 s |
| Max | 41 s (driver restart), else ~4.9 s | 2.86 s |
| Within 2 s | 17% | 84% |
| Job 2 micro-batch, median | 1.19 s | 0.66 s |

- **The median now meets the 2 s target, p95 doesn't** (the laptop had 99% within 2 s). **Decided: close enough for now**; the rest of the design comes first, and the report states both numbers. What's left is two micro-batches in a row: job 0 0.64 s, job 2 0.66 s, plus waiting for each trigger. Job 0 is the next lever (3 executors × 2 cores for 12 partitions).
- **Reproducible across a crash:** the two replays' 1,237 recommendations are identical, field for field, although the first replay had executors OOMKilled and all three drivers restarted mid-race.

### Fixed
- **Executors OOMKilled on the 256-core node.** The pods have no CPU limit, so each JVM sized its GC threads (163) and Netty pools for 256 processors; job 2's executors (2 GB heap, 3 GiB limit) reached 2.9 GB resident and were killed every minute or so. Now `-XX:ActiveProcessorCount` (4 for drivers, 2 for executors) and `MALLOC_ARENA_MAX=4` in `spark-defaults.conf`: job 2's executors stay at 1.4–2.0 GB, none lost since. Not set as CPU limits, which would throttle micro-batches.
- `deploy.sh train` waited for the batch pod before it existed and stopped at once; it now waits for the pod and checks that the Job succeeded.

### Noticed, not changed
- Stopping Spark applications log `cannot deletecollection` stack traces: the driver's Role lacks that verb, and our namespace account can't grant it (it doesn't hold it). Harmless: finished executors are deleted with their driver's pod.
- The old standalone Spark (`services/spark/spark.yaml`, master + 4 workers) still runs on the cluster, unused.

### Next
See TODO.md: NameNode HA, a failover demo on the cluster and the post-race evaluation (FR7) first.

## 2026-11-23 (afternoon): registry, Kafka/Cassandra manifests, races in HDFS; blocked by the node's disk

### Done on the cluster
- **Image registry** in our namespace (`services/registry`), NodePort 32500, password for push and pull. Pods pull `localhost:32500/<image>` with the `registry-pull` Secret; `setup.sh` makes the password, which is only stored in the cluster.
  - Why not GHCR: the GitHub token on the dev machine can't push packages, and a pull secret would have meant a personal GitHub token stored in the namespace.
  - Tested: a pod pulled from it with the secret (containerd accepts plain HTTP for localhost). Pushed `f1pit`, `f1pit-source`, `hdfs-ingest` 0.1.0.
- **Races in HDFS:** `jobs/hdfs-ingest` ran as a Job (now with `--no-telemetry`, and skipping races already copied): 117 folders, 770 files, 43 MB in `/races/<year>/<event>/`. It replaced a Job of the same name that had been stuck in `ImagePullBackOff` for 23 minutes, because the image `hdfs-ingest:latest` was in no registry.

### Written, not running
- `services/kafka/`: 3 KRaft brokers (each also a controller, `Parallel` start for the quorum), RF 3 / min ISR 2, auto topic creation off; Schema Registry; topics Job (`f1pit.topics`).
- `services/cassandra/`: 3 nodes joining one at a time, seed `cassandra-0`, `nodetool drain` on stop; schema Job from `jobs/f1pit/cassandra/schema.cql`.
- `services/spark-jobs/batch/`: standardize → curate → train v1 as one Job, Spark's Kubernetes mode (4 executors × 2 cores × 4 GB).
- `services/deploy.sh`: all steps in order, each waits until done.
- All validated with a server-side dry run.
- **Fixed in the stream-job manifests:** a fixed executor name prefix would have stopped a restarted driver from creating executors (the old `Error` pods keep the names). Spark's default prefix has a per-run ID.

### Blocked: the node's root disk is full
- Since 12:02 UTC the node has the `disk-pressure` taint: 1.1 GB free of 210 GB. Kafka's 3 pods were evicted; nothing new can be scheduled. Our pulls (~1.6 GB of images) probably tipped it, but the disk was already at ~99%: 52 GB images, 15 GB in the `observability` namespace, most of the rest outside any pod.
- Kafka and the Schema Registry are scaled to 0 (PVCs kept) so they don't keep adding to it.
- Needs a cluster admin: prune unused images, rotate logs. The images still to pull need ~2 GB more (Cassandra, Kafka, the Schema Registry, the f1pit layers on top of `apache/spark`).
- After that: `services/deploy.sh data && services/deploy.sh train`.

## 2026-11-23 (later): deployment decided, `.gitignore`

- **Kubernetes, with Spark in its native Kubernetes mode** (your decision, open decision 8.3; Architecture.md 4.12). Each stream job's driver is a Deployment in client mode and starts its own executor pods; batch jobs run as Jobs.
  - Gives: Kubernetes restarts a crashed driver, which standalone can't do for Python; no Spark master to make HA, so ZooKeeper is only needed for NameNode failover; each job gets exactly the executors it asks for.
  - Costs: a headless Service per driver and a Role that lets drivers create pods; executor start-up time after each restart; the one-node cluster can only show pod failover, not machine failover.
  - Checked: the namespace's service account may create pods, Services, ConfigMaps, roles and rolebindings.
  - `services/spark/spark.yaml` (standalone master + 4 workers, still running on the cluster) is to be replaced.
- **Root `.gitignore`:** the cluster kubeconfig (`*kubeconfig*.yaml`) and `__pycache__/` can no longer be committed by accident.
- **Manifests for stream jobs 0–2:** `services/spark-jobs/` (see its README), applied with `kubectl apply -k services/spark-jobs`.
  - Each driver is a Deployment (`strategy: Recreate`, so two drivers never share a checkpoint) with a headless Service the executors connect back to. Shared Spark settings are in `spark-defaults.conf`; service addresses and the image are in `kustomization.yaml`.
  - Sizing: job 0 3 executors × 2 cores; job 1 3 × 2 cores, 3 GB; job 2 2 × 1 core (2 shuffle partitions, as measured locally). The node has 256 cores and 1 TB, 17% requested.
  - Verified: a server-side dry run on the cluster accepts all objects (nothing created). Not run yet: the image isn't pushed (planned `ghcr.io/itnerddk/f1pit:0.1.0`), and Kafka, the Schema Registry and Cassandra have no manifests.
  - Not yet covered: the batch jobs as Kubernetes Jobs, emulator/Ingest, dashboard.

## 2026-11-23: telemetry ablation, Cassandra, dashboard

### Telemetry ablation (all 110 races, 162 M telemetry rows)
- **Result: telemetry features don't improve the pit model.** Held-out 2025: area under the precision-recall curve 0.310 with telemetry vs 0.311 timing-only; validation 0.327 vs 0.341. At the action threshold, recall 0.44 vs 0.47 at the same precision.
- It's not a bug: 99.9% of training laps have telemetry features, and the features barely differ between laps before a stop and other laps (e.g. full throttle 47.2% vs 46.3%).
- `off_track_count` is almost always 0: FastF1's `OffTrack` status means the car isn't on the circuit (garage), not track limits.
- The models in use stay timing-only. Job 1 still runs: its output is the "refined" telemetry summary in the dashboard, and the definition asked for the ablation, which this is.
- Worth stating in the report: air temperature and pit loss are among the most important features. Both are nearly constant per race, so the model partly learns which race it is in, not just the tyre state. Grouping training by race (cross-validation by race) would show how much.

### Cassandra (Architecture.md 4.8)
- Schema in `jobs/f1pit/cassandra/schema.cql`; written by two extra streaming queries in job 2's application (`f1pit/stream/store.py`), reading the output topics. Kafka gets the recommendation first, so a slow database write can't delay the live push. Costs: two more checkpoints.
- **Newest event wins:** rows carry a Cassandra write timestamp from their event time (+1 µs for a refinement), so retried batches and late refinements can't overwrite newer state. Tested: an older write sent after a newer one is ignored.
- `--cassandra` is optional; without it job 2 only writes to Kafka.

### Dashboard (Architecture.md 4.11)
- `jobs/dashboard`: FastAPI + WebSocket backend, one static page: field overview (advice, pit probability, window, wear, rejoin position, next tyre, reason), alert banner, per-car history with a pit-probability chart.
- `tools/local_stack.sh dashboard` serves it on http://localhost:8000.
- São Paulo 2024 (safety cars, VSC, red flag, rain) replayed end to end: 1,267 recommendations and the alerts in Cassandra; the API serves field, alerts and history.
- **Alert push, track status ingested → alert in the browser, at 20x: 0.9, 0.9, 1.3 and 1.6 s.** The target is 1 s. Measured while the full-data batch jobs ran on the same machine, so it needs measuring again on an idle machine or the cluster.

### Fixed
- Rain alerts: São Paulo gave 7 "rain started" alerts because the per-minute rain flag flickers. Now rain only counts as starting after 10 dry minutes. Test added (39 tests).
- `common.wait`: PySpark's `StreamingQuery` has no `sparkSession`; job 2 now waits on several queries.

### Noticed, not changed
- In a wet race the model can advise BOX_NOW for many laps in a row (São Paulo, car 1: laps 26–41). An imitation model reflects that teams *could* stop; a strategist would want it to calm down after a few laps of ignored advice. Post-race evaluation (FR7) would show how often this happens.

### Next
- Kafka Connect HDFS sinks (raw live log, archive as Parquet), Hive metastore service.
- Kubernetes manifests: Kafka (3 brokers), Schema Registry, Cassandra (3 nodes), the stream jobs as Deployments, dashboard; NameNode HA.
- Post-race evaluation: recommendations vs actual stops (FR7).

## 2026-11-22 (evening): latency target met, architecture updated

- **Latency now meets the 2 s target:** median 1.2 s, p95 1.7 s, 99% of laps within 2 s (one race at 10x, laptop). Before: median 2.2 s, p95 3.2 s. Two changes, both your suggestions:
  - **New topic `f1.race_events`** (3 partitions, keyed by replay): jobs 0 and 1 write everything job 2 needs to it, so job 2 reads 3 partitions instead of 24. One optional field per event kind holds that topic's record, so it stays fully typed. A bonus: one race's events stay in order. Costs: laps and session-wide events are stored twice in Kafka (a tiny share of the volume).
  - **Scoring inside the streaming query instead of `foreachBatch`:** the MLlib plan is built once when the query starts, not every micro-batch.
- Re-verified on the new path: two replays, one with jobs 1 and 2 killed halfway: 0 of 1,129 recommendations differ. A new test checks that job 2 receives exactly the events curate builds from the batch tables. 38 tests pass.
- **Driver recovery:** Architecture.md section 5 now has each stream job's driver run as a Kubernetes Deployment, which restarts it. Spark standalone can't restart a Python driver itself (`--supervise` only works in cluster mode, which standalone doesn't support for Python).
- **Architecture.md updated:** `replay_id`, `f1.session` and `f1.race_events` topics, job 1 (per-driver state, and why not the watermark join), job 2 (single topic, scoring in the query, recommend-then-refine), measured latency, open decisions 1 and 2 marked decided.
- **Data:** `tools/fetch_races.py --telemetry` downloads all races including telemetry (17 GB, git-ignored).

## 2026-11-22: first implementation, everything that runs without the cluster

### Status

| Part (Architecture.md) | State | Verified by |
|---|---|---|
| Downloader `fastf1/scrape.py` | Fixed (see below) | Run on a stand-in session made from a real race: output byte-identical to the server's 46 files, wrong races refused. Not run against FastF1 itself: it needs an F1TV login |
| HDFS ingest `jobs/hdfs-ingest` | Fixed (see below) | Copied races from a local web server into HDFS (the manifests' bde2020 images), skipped a mislabelled folder |
| Emulator + Ingest (4.1) | Done | Unit tests; a full race (1.42 M messages) sent in 9 s |
| Topics (4.2) | Done | `f1pit.topics` against Kafka 3.8 |
| Standardize, batch (3.2) | Done | All 110 published races: 120,491 laps, 0 rejected rows; 1 race quarantined (Spa 2021, 60 lap rows) |
| Curate (3.3) | Done | All races; full telemetry for 2 races on HDFS |
| Train + evaluate (3.4) | Done, timing features only | See "Model results" |
| Stream job 0 (4.5) | Done | Real Kafka + Schema Registry; DLQ tests |
| Stream job 1 (4.6) | Done | Same features as the batch job for all 1,129 laps of a race (0 differences) |
| Stream job 2 (4.7) | Done, writes to Kafka | Same output from two replays, one with jobs 1 and 2 killed (SIGKILL) halfway: 0 of 1,129 differ |
| Cassandra (4.8), Kafka Connect (4.10), Hive metastore service (4.9), backend + UI (4.11) | Not started | |
| Kubernetes manifests for Kafka, registry, jobs | Not started | |

Code: `jobs/f1pit/` (start with its README). 37 tests run in the same image as the jobs. `jobs/f1pit/tools/local_stack.sh` runs the whole pipeline in Docker on one machine.

Nothing is committed: the changes are on the `ai` branch, in the working copy.

### Decisions made today

1. **Job 1 uses per-driver state, not a watermark + interval join** (your decision, open decision 1). Tested first: a Spark watermark is global per query. With a 2024 race running, a 2021 replay was dropped completely, without an error, and so was a second replay of the same race. Per-lap aggregates also came out only after 5+ minutes of event time.
   - Now: state per (replay, driver). A lap is complete once that driver's telemetry has passed the lap end (Kafka keeps one driver's samples in order).
   - Gives: replays are independent; output follows the lap at once. Costs: our own code for duplicates and lateness; Python state is slower than Spark's built-in operators.
   - Verified: a 2021 race replayed alongside a 2024 race got recommendations for all 1,027 of its laps.
2. **Job 2 recommends at once, then refines** (your decision, open decision 2). Every feature is computed "as of" a timestamp from earlier events only. A late event (or the lap's telemetry) re-emits the rows it changes, with the same key, so consumers upsert.
   - Gives: no leakage, and curate and job 2 run the same code. The final output doesn't depend on how topics and drivers interleave, which a test checks over 50 random interleavings.
   - Costs: up to two messages per lap; order within one key of one topic is still required, which Kafka guarantees.
3. **`replay_id` in every message and key.** Without it two replays of one race share keys and state. Batch data uses `replay_id = session_id`.
4. **New topic `f1.session`** (track, year, round), sent first by the emulator. Job 2 needs the track for race length and pit loss.
5. **The Ingest envelope carries `driver` and `t0`.** Car/pos rows have no driver column (it is in the file name), and laps, weather and track status only have times relative to `t0`. Without them job 0 can't be stateless.
6. **`session_id` round numbers come from `f1pit/calendar.csv`** (taken from FastF1's schedule). Most published `meta.json` files don't have the round.
7. **Degradation model is a linear regression, not a GBT** (Architecture.md 4.9 says GBT). The window calculation needs a rate per lap and must extrapolate past the longest stints seen. Trees can't extrapolate. Costs: less flexible shape.
8. **Two thresholds.** The NFR comparison holds precision at the baseline's level and compares recall. At that threshold about half of all laps are flagged, which a strategist can't use, so the advice uses the best-F1 threshold instead.
9. **Spark 3.5.3**, as in `services/spark/spark.yaml`, although Lecture 4 covers 4.x. The Cassandra connector has no Spark 4 release. Costs: Python 3.8 in the image, so the code avoids newer syntax.
10. **Position is computed live** from lap end times, not taken from FastF1's `Position` column, which FastF1 may correct afterwards. It agrees with FastF1 on 99.5% of laps.
11. **Results, `IsPersonalBest`, `Deleted` and `DeletedReason` are not ingested.** They are filled in after the fact and would leak the future.

### Model results (timing features, 109 races)

Trained on 2020–2023, threshold chosen on 2024, tested on held-out 2025. "Pits within 3 laps", 8.6% of laps positive.

| 2025 test | Recall | Precision | Laps flagged |
|---|---|---|---|
| Baseline (median stint length per compound and track) | 0.62 | 0.15 | 35% |
| Model at the evaluation threshold | 0.87 | 0.146 | 51% |
| Model at the action threshold | 0.48 | 0.33 | 12% |

- Area under the precision-recall curve: 0.32.
- The NFR (beat the baseline on recall) is met: +25 points of recall. Precision at the threshold picked on 2024 ended 0.6 points below the baseline's on 2025, so the report should state both numbers.
- Degradation model, mean error on 2025 laps: 0.85 s, against 0.94 s for "no degradation".
- Not done: the telemetry ablation. It needs the telemetry of many races (the code is ready: `train.py --features telemetry`).

### Measured on one machine (20 cores, all services in Docker, one replica each)

- **Latency, lap end → recommendation in Kafka, at 10x: median 2.2 s, p95 3.2 s.** (Met later the same day, see the entry above.) On the way down from 4.5 s:
  - The HDFS client waits 400 ms before re-checking that a file closed. Checkpoints close several files per batch → retry delay set to 20 ms (4.5 → 2.8 s).
  - Job 0's generated code exceeded the JVM's 64 KB method limit, and Spark retried compiling it every batch → whole-stage code generation off for job 0 (→ 2.35 s).
  - What's left is job 2's fixed cost of about 1.1 s per micro-batch: reading 24 Kafka partitions and running the state store (0.65 s), and building the MLlib scoring plan (0.33 s). Its own logic takes about 1 ms.
  - Options, each with a cost:
    - job 2 subscribes only to topics with fewer partitions;
    - score with the trained trees in Python instead of MLlib's DataFrame `transform`, which drops MLlib from the live path;
    - measure on the real cluster before choosing.
- **Throughput:** Ingest 158k messages/s. Job 1 handled about 3,000 rows/s with 6 local cores (a race at 20x is about 3,500/s).
- **A full race as fast as possible:** all 1,417,623 messages arrived in the right topics; row counts equal the batch tables exactly; DLQ empty.

### Bugs found in the team's code and data (fixed in the working copy)

- **Published data, server root `2020`–`2025`:** the old scraper used the 2021 calendar for every year, and FastF1 fuzzy-matches names it can't find. So `2024/portuguese_grand_prix` is the Japanese GP, `styrian` and `russian` are copies of Austria, `french` = Belgium, `turkish` = Britain. That would put races into training twice. Fixed in code by `357f65f`, but the old folders are still on the server.
- **`new/` is correct but incomplete:** 2023–2025 lack Australia, China, Miami, Canada, Singapore and Las Vegas; 2020 lacks four races. 110 races in total.
- **`fastf1/scrape.py`:**
  - never saved `laps.csv`, which every model needs;
  - asked FastF1 by name (fuzzy), so a wrong race could be saved under the right name;
  - an interrupted run left a folder that later runs skipped.
  - Now: asks by round number, checks the race name, lap count and drivers, quarantines failures with the reason, writes to a temporary folder first, adds `year` and `round` to `meta.json`, and takes the seasons as arguments.
- **`jobs/hdfs-ingest`:**
  - copied only meta, weather, car and pos (no laps, track status or race control);
  - `exclude=("robots.txt")` is a string, not a tuple, so it matched substrings;
  - the root's `new/` folder would have been read as a year.
  - Now: reads `new/` by default, copies every file, skips folders whose `meta.json` names another race, and writes `meta.json` last as a "complete" marker.

### Found and fixed during testing

- `topics.py`: the admin client was garbage-collected before topic creation finished.
- Pit loss compared stop laps with the race median, giving 48 s at Imola (wet start, then dry). Now compared with the neighbouring laps: 28.5 s.
- `0 days` durations (no time part) were rejected; the quarantine output showed it.
- A safety car didn't trigger "box now" when the mandatory second compound was still unused.
- Position data could lag car data by more than the 60 s job 1 waited for it. Now 5 minutes.

### Open issues for the design (need a decision)

1. ~~**Spark standalone has no cluster deploy mode for Python applications.**~~ Resolved: Architecture.md now uses Kubernetes Deployments. Section 5's driver-restart plan doesn't work as written for PySpark. Options: run each driver as a Kubernetes Deployment (client mode, restarted by Kubernetes), or use Spark on Kubernetes. The checkpoint recovery itself works (tested with SIGKILL).
2. ~~The 2 s latency target~~: met, see the entry above.
3. ~~**Telemetry data**~~: approved, downloading.

### Next

- Cassandra sink in job 2 (upsert keyed by replay, driver, trigger, ts) + backend/WebSocket UI.
- Kafka Connect HDFS sinks, Hive metastore service.
- Kubernetes manifests: Kafka (3 brokers), Schema Registry, the jobs; NameNode HA.
- On the cluster: latency, throughput with 4 concurrent races, and failover.
