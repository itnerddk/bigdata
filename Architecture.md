# Architecture

Status: draft. Decided items are marked **Decided**; the rest are open. Every component lists what it gives us and what it costs, since every choice is a trade-off (Lecture 6).

**HA = high availability:** the component keeps working (no lost data, little or no downtime) when one of its machines fails. The project spec requires storage and processing to be scalable and HA; ingest and UI are not required to be ("no HA required").

## 1. The shape in one paragraph

Historical races are stored in a **data lake on HDFS** (Lecture 2 zones: Raw → Standardized → Curated, plus Quarantine; Landing is merged into Raw, see 4.4). A **replay producer** reads one race and sends it through **Kafka** as **Avro** events, one topic per FastF1 dataset, in event-time order. **Spark Structured Streaming** turns the high-rate telemetry into per-lap features and keeps a live per-race state that produces pit recommendations using **MLlib** models. **Spark SQL + MLlib** batch jobs build those models from the Curated zone. Recommendations go back into Kafka (live push to the UI) and into **Cassandra** (history, reconnects, post-race evaluation). **Kafka Connect** archives the streamed events into HDFS as Parquet (Lecture 3: "Avro in motion, Parquet at rest").

```mermaid
flowchart LR
    subgraph SRC["Source"]
        F1[FastF1 API<br/>F1TV auth]
    end

    DLR[Downloader<br/>Python + FastF1<br/>validates each session]

    subgraph LAKE["HDFS data lake (HA)"]
        R[Raw<br/>CSV as FastF1 delivers it,<br/>per dataset, by year/round]
        Q[Quarantine<br/>sessions that failed validation]
        S[Standardized<br/>Parquet, one schema,<br/>UTC event time]
        C[Curated<br/>lap features, pit-loss table,<br/>training sets]
        M[Models<br/>versioned MLlib pipelines]
        CK[Streaming checkpoints]
        AR[Archive<br/>streamed events + recs,<br/>Parquet]
    end

    subgraph BUS["Kafka cluster (HA) + Schema Registry"]
        T1[[f1.car / f1.pos]]
        T2[[f1.laps]]
        T3[[f1.track_status / f1.race_control / f1.weather]]
        T4[[f1.lap_features]]
        T5[[f1.recommendations / f1.alerts]]
    end

    subgraph SPARK["Spark cluster (HA)"]
        B0[Batch: Spark<br/>standardize]
        J1[Stream job 1<br/>telemetry → lap features]
        J2[Stream job 2<br/>race state → recommendations]
        B1[Batch: Spark SQL<br/>curate features]
        B2[Batch: MLlib<br/>train + evaluate]
    end

    DB[(Cassandra<br/>RF=3)]
    KC[Kafka Connect<br/>HDFS sink]
    UI[Backend + dashboard]
    RP[Replay producer]

    F1 --> DLR
    DLR -->|valid| R
    DLR -->|invalid| Q
    R --> B0 --> S
    S --> RP
    RP --> T1 & T2 & T3
    T1 & T2 --> J1 --> T4
    T2 & T3 & T4 --> J2
    M --> J2
    J2 --> T5
    J2 --> DB
    S --> B1 --> C --> B2 --> M
    J1 & J2 -.-> CK
    T1 & T2 & T3 & T5 --> KC --> AR
    T5 --> UI
    DB --> UI
```

## 2. Decisions so far

| Topic | Decision | Why |
|---|---|---|
| Distributed storage | **HDFS** (Decided) | Required scalable/HA storage; Spark reads it with data locality; NameNode HA covered in Lecture 2 |
| Message format | **Avro + Schema Registry** (Decided) | Events are produced and consumed one record at a time, so a row format fits (Lecture 2); the schema is checked and can evolve |
| Format at rest | **Parquet** | Analytics read a few columns of many rows; column pruning and predicate pushdown (Lectures 2, 4) |
| Architecture pattern | **Data lake zones + event streaming** | Kappa/Lambda aren't covered in the course. The zones (Lecture 2) and the Avro→Kafka→Parquet handoff (Lectures 2–3) are, and they describe the same split between batch and stream |
| Serving database | **Cassandra** | See section 4.7 |
| Processing | **Spark** (SQL, Structured Streaming, MLlib) | One engine for batch and stream; satisfies the "≥ 2 Spark frameworks" requirement with three |

## 3. Data flow, step by step

1. **Download + validate (Python, once):** FastF1 → Raw. One F1TV account, 2018–2025 races. Each session is checked before it's written (all datasets present, laps and telemetry not empty, expected drivers present); failures go to Quarantine with the reason. Not HA (the spec places no requirement on ingest).
2. **Standardize (Spark batch):** Raw → Standardized. Fix types, convert all timestamps to UTC `Date` (FastF1 says `Time` on car/pos data is inaccurate), add `session_id`, write Parquet partitioned by `year/round/dataset`.
3. **Curate (Spark SQL):** Standardized → Curated. Per-lap joined table (laps + aggregated telemetry + track status + weather), fuel-corrected lap deltas, pit-lane loss per track, baseline stint lengths, labelled training set (`pits_within_k`).
4. **Train (MLlib):** Curated → Models. Degradation regressor and pit-within-k classifier, evaluated on held-out 2025 races, saved as versioned PipelineModels.
5. **Replay:** Standardized → Kafka. Merges all datasets of one race into event-time order and sends them at `speed_factor`. Laps are sent at lap end, which is when they'd be known live.
6. **Stream job 1:** `f1.car` (+ `f1.pos`) joined to `f1.laps` → `f1.lap_features`.
7. **Stream job 2:** `f1.laps` + `f1.lap_features` + session-wide topics → race state → models → `f1.recommendations`, `f1.alerts`, Cassandra.
8. **Archive:** Kafka Connect HDFS sink lands topics as Parquet for post-race evaluation (FR7).
9. **Present:** the backend consumes `f1.recommendations`/`f1.alerts` and pushes them over WebSocket; history and the initial page load come from Cassandra.

## 4. Components: what, why, and what it costs

### 4.1 Replay producer
- **What:** Python process; reads one race from Standardized, sleeps `Δt / speed_factor` between events, produces Avro to Kafka.
- **Why custom instead of Kafka Connect:** Connect copies data as fast as possible; we need **timed** release in event-time order across six datasets. That's the whole "simulate streaming" requirement.
- **Keys:** `session_id:driver` for per-driver topics (ordering is only guaranteed within a partition, Lecture 3); `session_id` for session-wide topics.
- **Costs:** single process, not HA. Allowed by the spec, and a crash only means restarting the replay. At high speed factors it's the throughput ceiling → run one producer per race.

### 4.2 Kafka (+ Schema Registry)
- **What:** 3 brokers in KRaft mode, `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all` + idempotence.
- **Why:** decouples producer, stream jobs, archiver and UI (each is its own consumer group and reads independently). Keeps the log, so a crashed Spark job resumes from its offsets, and the replay can be re-read. That's the "replayable source" half of exactly-once (Lecture 4).
- **Why RF=3 / min ISR=2:** survives one broker loss and still accepts writes (Lecture 3: "factor 3 survives one machine and still leaves a spare").
- **Partitions** = the cap on consumer parallelism (Lecture 3):

| Topic | Key | Rate per race (1x) | Partitions |
|---|---|---|---|
| `f1.car` | session:driver | ~85/s | 12 |
| `f1.pos` | session:driver | ~90/s | 12 |
| `f1.laps` | session:driver | ~0.25/s | 6 |
| `f1.track_status`, `f1.race_control`, `f1.weather` | session | rare / 1 per min | 3 |
| `f1.lap_features` | session:driver | ~0.25/s | 6 |
| `f1.recommendations` | session:driver | ~0.3/s | 6 |
| `f1.alerts` | session | rare | 3 |

- **Retention:** 7 days (Kafka default) on all topics. Inputs can be regenerated by replaying; history lives in Cassandra and the HDFS archive.

#### Topic specification

Common conventions:
- `session_id` = `<year>_<round>_<session>`, e.g. `2024_05_R`.
- `driver` = car number as string (FastF1 convention), e.g. `"44"`.
- `ts` = event time, Avro `timestamp-millis` in UTC (from FastF1 `Date`, not the inaccurate `Time`).
- Durations are `long` milliseconds; nullable fields are Avro unions `["null", T]`.

**Input topics** (produced by the replay producer, one message per FastF1 row):

| Topic | One message = | Fields | Consumed by |
|---|---|---|---|
| `f1.car` | one car telemetry sample (~every 240 ms per car) | `session_id, driver, ts, speed` (km/h), `rpm, gear, throttle` (0–100; 104 = invalid), `brake` (bool), `drs` (int code) | Job 1, Connect |
| `f1.pos` | one position sample (~every 220 ms per car) | `session_id, driver, ts, x, y, z` (1/10 m), `status` (OnTrack / OffTrack) | Job 1 (corner detection, off-track), Connect |
| `f1.laps` | one completed lap of one driver, sent at lap end | `session_id, driver, lap_number, ts` (lap end), `lap_start_ts, lap_time_ms?, sector1_ms?, sector2_ms?, sector3_ms?, speed_i1?, speed_i2?, speed_fl?, speed_st?, compound` (SOFT/MEDIUM/HARD/INTERMEDIATE/WET/UNKNOWN), `tyre_life, fresh_tyre, stint, position?, track_status` (codes seen during the lap), `is_accurate, pit_in, pit_out` | Job 1 (lap boundaries), Job 2, Connect |
| `f1.track_status` | one track status change | `session_id, ts, status` (1 clear, 2 yellow, 4 SC, 5 red, 6 VSC, 7 VSC ending), `message` | Job 2, Connect |
| `f1.race_control` | one race control message | `session_id, ts, category` (Flag/Drs/CarEvent/Other), `message, flag?, scope?, sector?, driver?, lap?` | Job 2 (e.g. pit exit closed, penalties), Connect |
| `f1.weather` | one weather reading (1 per minute) | `session_id, ts, air_temp, track_temp` (°C), `humidity` (%), `pressure` (mbar), `rainfall` (bool), `wind_speed` (m/s), `wind_direction` (°) | Job 2, Connect |

`pit_in`/`pit_out` are needed so job 2 knows a stop happened (reset stint state) and for evaluation. They are **never model inputs** (that would leak the answer).

**Derived topics** (produced by the stream jobs):

| Topic | One message = | Fields | Produced by → consumed by |
|---|---|---|---|
| `f1.lap_features` | telemetry summary of one lap of one driver | `session_id, driver, lap_number, ts` (lap end), `n_samples` (data quality), `top_speed, min_corner_speed_avg` (mean of minimum speed in slow corners), `full_throttle_pct, braking_pct, lockup_count` (brake + sudden speed drop), `traction_index` (throttle vs. acceleration out of slow corners), `off_track_count` | Job 1 → Job 2, Connect |
| `f1.recommendations` | the current recommendation for one driver, sent after each of their laps and on race-wide events | `session_id, driver, lap_number, ts, action` (STAY_OUT / WINDOW_OPEN / BOX_NOW), `pit_prob_k` (probability of pitting within k laps), `laps_to_window?, degradation_s_per_lap, degradation_vs_field, rejoin_position?, rejoin_car_ahead?, rejoin_car_behind?, suggested_compound?, reason` (short text: which signal triggered it), `model_version` | Job 2 → backend/UI, Connect (+ written to Cassandra) |
| `f1.alerts` | one race-wide event that changes pit decisions | `session_id, ts, type` (SC_DEPLOYED / VSC_DEPLOYED / RAIN_STARTED / PIT_EXIT_CLOSED / ...), `drivers_affected` (array: e.g. cars for which a stop is now cheap), `message` | Job 2 → backend/UI, Connect |

- **Costs:** three more machines to run; ordering only within a partition (fine, because everything that needs ordering shares a key); at-least-once by default, so sinks must be idempotent.

### 4.3 Avro + Schema Registry
- **Why:** one schema per topic, registered once; messages carry only a schema ID (Lecture 2). Producers and consumers can be deployed independently, and adding a field (e.g. a new telemetry channel) is a compatible change.
- **Why Avro over Protobuf** (both are compact binary formats with schemas and schema evolution, and both work with the Schema Registry):
  - Covered in the course, and the Hadoop ecosystem uses it natively: Spark has built-in `from_avro`/`to_avro`, and Kafka Connect's AvroConverter → HDFS Parquet sink is the exact pipeline in Lecture 3.
  - No code generation: schemas are JSON and read at runtime, which suits a Python stack. Protobuf needs `.proto` files compiled to classes (and descriptor files for Spark's `from_protobuf`).
  - Slightly smaller messages: Avro writes no field tags, because the reader uses the writer's schema.
  - **What we give up:** Protobuf's generated, strongly typed classes and its ability to decode a message without the writer's schema (field numbers are in the message). With Avro, every consumer depends on the registry to look up the writer's schema.
- **Costs:** one more service (the registry); not human-readable when debugging; Spark's `from_avro` doesn't understand the registry's 5-byte header out of the box, so we strip it and fetch the schema ourselves. That's an implementation risk to test early.

### 4.4 HDFS data lake
- **What:** NameNode HA (active + standby, JournalNode quorum, ZooKeeper failover), DataNodes with replication 3.
- **Why:** scalable, HA storage that is required by the spec; Spark tasks run where the blocks are (data locality, Lectures 2 and 4); holds raw data, curated tables, models and streaming checkpoints in one place.
- **Why zones:** Raw keeps the original data, so a bug in standardization can be fixed and re-run without downloading again (FastF1 needs auth and is rate-limited). Curated is what the training jobs and analysts read.
- **Why Landing is merged into Raw:** in Lecture 2, Landing is a temporary area where data arrives unvalidated from a source we don't control, and Raw holds the validated copy. Our only source is our own downloader, which has each session fully in memory before writing, so it can validate first and write straight to Raw. A separate Landing zone would be a copy with no job of its own.
  - **What we give up:** the rejected originals are not in Raw. Quarantine keeps them with the reason, so they can be re-checked if the validation rules change.
- **Format per zone, and whether the access pattern fits it:**

| Zone / data | Format | Read by | Access pattern | Fit |
|---|---|---|---|---|
| Raw | CSV/JSON as FastF1 delivers it | Standardize job | Read once, everything | Format doesn't matter |
| Standardized: laps (~30 columns) | Parquet | Curate job, training | A few columns (lap time, tyre life, compound, pit times) over all seasons | **Good**: column pruning |
| Standardized: car/pos (6–8 narrow columns) | Parquet | Curate job (historical lap features) | Most columns, filtered by session/driver/time | **Medium**: little to prune, but strong per-column compression (gear, brake, DRS repeat a lot) and row-group statistics skip data outside the filter |
| Standardized: any dataset | Parquet | Replay producer | **Whole rows**, one race, in time order | **Poor**: Parquet must stitch rows back together. Accepted: one race is ~1.2M small rows, read once per replay and sorted in memory anyway |
| Curated: feature/training tables | Parquet | MLlib training, evaluation | Selected feature columns over many rows | **Good** |
| Archive (Connect sink) | Parquet | Post-race evaluation | Few columns (driver, lap, action, actual pit lap) | **Good** |

  The replay producer is the one reader that wants rows. Alternative: keep a replay copy in Avro (row format) per race. That doubles storage of the input data for a read that only happens once per demo, so we accept the mismatch.
- **Costs:** NameNode memory limits the number of files, so we avoid small files (compact the streaming archive); not suited to low-latency random reads, which is why the UI doesn't read from HDFS.

### 4.5 Stream job 1: telemetry → lap features
- **What:** Structured Streaming; **stream-stream interval join** of `f1.car` with `f1.laps` on driver and `Date BETWEEN LapStartDate AND LapStartDate + LapTime`, with watermarks; aggregates per lap/sector: min corner speed, full-throttle %, traction proxy, lock-up count, top speed.
- **Why:** this is the high-volume path (~175 events/s per race at 1x), so it's where the scaling argument lives. The work is partitioned by driver, so it parallelises across executors.
- **Watermark:** a lap event arrives at lap end, so telemetry must be held in state for at least one lap (~90 s, longer under SC). Watermark ≈ 5 min event time, which is about 20 cars × 4 Hz × 300 s ≈ 24k rows of state per race. Small.
- **Costs:** the join adds up to one lap of latency to the *telemetry* features (but not to the lap-time features, which arrive with the lap event); watermark tuning is a trade between completeness and memory.

### 4.6 Stream job 2: race state → recommendations
- **What:** union of `f1.laps`, `f1.lap_features`, `f1.track_status`, `f1.weather` (and `f1.race_control`) in a common envelope, **grouped by `session_id`**, with stateful processing (`applyInPandasWithState`). Applies the MLlib models and the pit-loss table, writes via `foreachBatch` to Kafka and Cassandra. Trigger ≈ 500 ms.
- **Why keyed by session, not driver:** with per-driver keys, each state can only see its own driver's events. Several outputs need the **whole field**:
  - rejoin position if pitting now = this driver's race time + pit loss compared with every other driver's race time;
  - gap to the car behind/ahead (undercut threat) needs the neighbours' lap end times;
  - SC/VSC, rainfall and weather apply to all drivers, so with per-driver keys they would have to be copied to 20 keys;
  - "degradation rate compared with the field" needs all drivers' rates.
- **Alternatives considered:**
  - *Per-driver state + session events copied to each driver key:* parallel per driver, but still can't compute rejoin position or gaps.
  - *Two stages (per-driver scoring → Kafka → per-race combine):* per-driver parallelism for the model scoring, but an extra Kafka hop and micro-batch (+0.5–1 s), which threatens the 2 s target.
  - *Per race (chosen):* one stage, all information in one place. Per-race volume after job 1 is tiny (under 1 event/s: ~0.25/s lap events, ~0.25/s lap features, plus occasional session events), so one state per race is cheap.
- **Fast path:** a track status change to SC/VSC, or rainfall, emits an alert in the same micro-batch (≤ 1 s target).
- **Costs:** parallelism is per race, not per driver. That's fine for the workload and scales with concurrent races, but it's a deliberate limit worth stating in the report.

### 4.7 Cassandra (serving database)
- **What:** 3+ nodes, RF=3, writes and reads at `QUORUM` (R + W > N gives consistent reads, Lecture 5).
- **Table sketch:** `recommendations((session_id, driver), lap DESC, ...)`: one partition per driver per race, newest lap first; plus `latest_by_session(session_id, driver, ...)` for the field overview.
- **Why Cassandra over MongoDB:**
  - **Write-heavy, append-like time series with known queries** ("latest for this race", "history for this driver in this race"). That's exactly Cassandra's partition key + clustering order model.
  - **Masterless:** losing a node doesn't pause writes. A MongoDB replica set has to elect a new primary first (seconds without writes), which hurts during a live race.
  - **Writes are upserts** keyed by (session, driver, lap), so Spark's at-least-once retries simply overwrite. That's the idempotent sink we need.
  - Mature Spark connector.
- **What we give up:** no ad-hoc queries or joins, and queries must name the partition key. MongoDB's flexible documents and secondary indexes would make exploratory queries easier. We don't need that, because exploration runs in Spark over HDFS; the database only serves the UI and evaluation.

### 4.8 Spark batch: Spark SQL + MLlib
- **Relation to stream job 1:** both compute per-lap telemetry features, but on different data and for different purposes. The batch job computes them for **all historical laps** (2018–2025) so the models have training data; job 1 computes them **live** for the race being replayed so the models can be applied. The model only works if both produce identical features, so the feature logic is written **once** as a DataFrame function and used by both (Structured Streaming uses the same DataFrame API as batch, Lecture 4). Otherwise the live features drift from what the model was trained on (training/serving skew).
  The batch job also produces things job 1 doesn't: labels (`pits_within_k`), fuel-corrected lap deltas, pit-lane loss per track, and baseline stint lengths.
- **Spark SQL:** builds the Curated tables. DataFrames let Catalyst prune columns and push filters into Parquet (Lecture 4).
- **MLlib (`pyspark.ml`):** GBT regressor (degradation), GBT/random forest classifier (pit-within-k), compared with the stint-length baseline.
- Models are saved to HDFS and loaded by stream job 2 at startup; retraining is an offline step between races.

### 4.9 Kafka Connect HDFS sink
- **Why:** archives streamed events and recommendations into HDFS as Parquet with configuration, not code (Lecture 3). That's needed to compare recommendations with what teams actually did (FR7).
- **Costs:** one more cluster of workers; flush size must be tuned to avoid small files.

### 4.10 Backend + dashboard
- **What:** small web backend (consumer group on `f1.recommendations`/`f1.alerts`) → WebSocket → dashboard. Initial load and history come from Cassandra.
- **Why both Kafka and the database:** Kafka gives the live push with no polling; Cassandra gives state to a client that connects mid-race.
- **Costs:** not HA (allowed by the spec).

## 5. High availability: where the single points of failure are

| Component | Failure | What happens | Tactic (Bass et al.) |
|---|---|---|---|
| Kafka broker | 1 of 3 down | Partition leaders re-elected from in-sync followers; writes continue (min ISR 2) | Redundant spare, heartbeat |
| HDFS NameNode | active down | Standby takes over via ZooKeeper failover; JournalNodes hold the edit log | Redundant spare, state resync |
| HDFS DataNode | 1 down | Blocks read from the other 2 replicas, re-replicated | Redundant spare, repair |
| Spark executor | down | Lost partitions recomputed from lineage | Rollback / retry |
| **Spark driver** | down | **Job is gone** (Lecture 4). Mitigation: cluster deploy mode with automatic restart; resumes from checkpoint + Kafka offsets | Escalating restart, state resync |
| Spark master (standalone) | down | Standby master via ZooKeeper | Redundant spare |
| Cassandra node | 1 of 3 down | QUORUM (2 of 3) still met; no failover needed | Redundant spare, voting |
| Replay producer / UI | down | Restart manually; outside HA scope per spec | — |

## 6. Latency budget (lap end → dashboard, target ≤ 2 s)

| Step | Estimate |
|---|---|
| Producer → Kafka (`acks=all`) | 10–50 ms |
| Stream job 2 micro-batch (trigger 500 ms + processing) | 0.5–1 s |
| Kafka → backend → WebSocket | 50–100 ms |
| **Total** | **~1–1.5 s** |

Lap-time features meet this. Telemetry features from job 1 arrive one micro-batch later than the lap event; job 2 can either wait briefly for them or update the recommendation when they arrive. **(Open)**

## 7. Expected bottlenecks
- **Telemetry join state** in job 1: grows with watermark × cars × concurrent races.
- **Micro-batch floor:** Spark can't go far below a few hundred ms per batch (Lecture 4). That's fine for 1–2 s targets.
- **Replay producer:** single process per race.
- **Job 2 per-race parallelism:** by design, see 4.6.
- **Small files** from streaming checkpoints and the Connect sink, which add load on the NameNode.

## 8. Open decisions
1. Telemetry → lap mapping: interval join (current lean) vs. stateful buffering per driver vs. mini-sectors by track position.
2. Whether job 2 waits for telemetry features or recommends first and refines later.
3. Deployment: Kubernetes (used in course exercises; uni cluster available) vs. Spark standalone + VMs. Postponed until the design is settled.
4. Hive metastore over the Curated zone, so tables are shared between Spark SQL sessions (optional).
