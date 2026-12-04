# Architecture

Status: draft. Decided items are marked **Decided**; the rest are open. Every component lists what it gives us and what it costs, since every choice is a trade-off (Lecture 6).

**HA = high availability:** the component keeps working (no lost data, little or no downtime) when one of its machines fails. The project spec requires storage and processing to be scalable and HA; ingest and UI are not required to be ("no HA required").

## 1. The shape in one paragraph

Historical races are stored in a **data lake on HDFS** (Lecture 2 zones: Raw → Standardized → Curated, plus Quarantine; Landing is merged into Raw, see 4.4). A **live source emulator** replays one race from Raw in event-time order, imitating a live feed, and **Ingest** writes every data point unchanged to one raw **Kafka** topic, `f1.ingest`. **Stream job 0** applies the same standardization as the batch job and fans the events out as **Avro**, one topic per FastF1 dataset. **Spark Structured Streaming** turns the high-rate telemetry into per-lap car telemetry and keeps a live per-race state that produces pit recommendations using **MLlib** models. **Spark SQL + MLlib** batch jobs build those models from the Curated zone. Recommendations go back into Kafka (live push to the UI) and into **Cassandra** (history, reconnects, post-race evaluation). **Kafka Connect** lands the raw stream in HDFS and archives recommendations as Parquet (Lecture 3: "Avro in motion, Parquet at rest"). A **Hive metastore** names the lake's tables, so every Spark job and Connect share one catalogue.

```mermaid
flowchart LR
    subgraph SRC["Source"]
        F1[FastF1 API<br/>F1TV auth]
    end

    DLR[Downloader<br/>Python + FastF1<br/>validates each session]
    EMU[Live source emulator<br/>replays Raw in event time]
    ING[Ingest<br/>one data point per message]

    subgraph LAKE["HDFS data lake (HA)"]
        R[Raw<br/>CSV as FastF1 delivers it,<br/>per dataset, by year/round]
        Q[Quarantine<br/>sessions that failed validation]
        S[Standardized<br/>Parquet, one schema,<br/>UTC event time]
        C[Curated<br/>lap features, pit-loss table,<br/>training sets]
        M[Models<br/>versioned MLlib pipelines]
        CK[Streaming checkpoints]
        RL[Raw live log<br/>f1.ingest as JSON]
        AR[Archive<br/>recommendations + alerts,<br/>Parquet]
    end

    HMS[(Hive metastore<br/>table catalogue)]

    subgraph BUS["Kafka cluster (HA) + Schema Registry"]
        T0[[f1.ingest<br/>raw JSON]]
        TD[[f1.ingest.dlq]]
        T1[[f1.car / f1.pos]]
        T2[[f1.laps]]
        T3[[f1.track_status / f1.race_control / f1.weather]]
        T4[[f1.car_telemetry]]
        T5[[f1.recommendations / f1.alerts]]
        T6[[f1.race_events<br/>everything job 2 needs]]
    end

    subgraph SPARK["Spark cluster (HA)"]
        B0[Batch: Spark<br/>standardize]
        J0[Stream job 0<br/>standardize → Avro]
        J1[Stream job 1<br/>telemetry → per-lap car telemetry]
        J2[Stream job 2<br/>race state → recommendations]
        B1[Batch: Spark SQL<br/>curate features]
        B2[Batch: MLlib<br/>train + evaluate]
    end

    DB[(Cassandra<br/>RF=3)]
    KC[Kafka Connect<br/>HDFS sink]
    UI[Backend API + dashboard]

    F1 --> DLR
    DLR -->|valid| R
    DLR -->|invalid| Q
    R --> B0 --> S
    R --> EMU --> ING --> T0
    T0 --> J0
    J0 --> T1 & T2 & T3
    J0 -->|unparseable| TD
    B0 -. same standardize function .- J0
    T1 & T2 --> J1 --> T4
    J0 & J1 --> T6 --> J2
    M --> J2
    J2 --> T5
    J2 --> DB
    S --> B1 --> C --> B2 --> M
    J0 & J1 & J2 -.-> CK
    T0 --> KC
    T5 --> KC
    KC --> RL & AR
    T5 --> UI
    DB --> UI
    HMS -.- B0 & B1 & B2 & KC
```

## 2. Decisions so far

| Topic | Decision | Why |
|---|---|---|
| Distributed storage | **HDFS** (Decided) | Required scalable/HA storage; Spark reads it with data locality; NameNode HA covered in Lecture 2 |
| Message format | **Avro + Schema Registry** (Decided) | Events are produced and consumed one record at a time, so a row format fits (Lecture 2); the schema is checked and can evolve. Exception: `f1.ingest` is raw JSON on purpose (see 4.1) |
| Format at rest | **Parquet** | Analytics read a few columns of many rows; column pruning and predicate pushdown (Lectures 2, 4) |
| Live input | **Emulator + Ingest → raw `f1.ingest`** (Decided) | Imitates a real live feed, so everything from Ingest onwards would stay the same against a real source (see 4.1) |
| Standardization | **One Spark function, used by the batch job and stream job 0** (Decided) | The live path receives raw data, so it must standardize exactly like the batch job, or live features drift from training (see 4.5) |
| Table catalogue | **Hive metastore, Spark SQL as the engine** (Decided) | Named tables shared by all jobs and Connect; Hive's own engine would need YARN and couldn't share code with stream job 0 (see 4.9) |
| Architecture pattern | **Data lake zones + event streaming** | Kappa/Lambda aren't covered in the course. The zones (Lecture 2) and the Avro→Kafka→Parquet handoff (Lectures 2–3) are, and they describe the same split between batch and stream |
| Serving database | **Cassandra** | See section 4.8 |
| Processing | **Spark** (SQL, Structured Streaming, MLlib) | One engine for batch and stream; satisfies the "≥ 2 Spark frameworks" requirement with three |
| Deployment | **Kubernetes, with Spark in its native Kubernetes mode** (Decided) | Kubernetes restarts a crashed PySpark driver, which Spark standalone can't; there is no Spark master to make HA (see 4.12) |

## 3. Data flow, step by step

1. **Download + validate (Python, once):** FastF1 → Raw. One F1TV account, 2018–2025 races. Each session is checked before it's written (all datasets present, laps and telemetry not empty, expected drivers present); failures go to Quarantine with the reason. Not HA (the spec places no requirement on ingest).
2. **Standardize (Spark batch):** Raw → Standardized. Fix types, convert all timestamps to UTC `Date` (FastF1 says `Time` on car/pos data is inaccurate), add `session_id`, write Parquet partitioned by `year/round/dataset`, register the tables in the metastore. The transformation is the same function stream job 0 uses.
3. **Curate (Spark SQL):** Standardized → Curated. Per-lap joined table (laps + aggregated telemetry + track status + weather), fuel-corrected lap deltas, pit-lane loss per track, baseline stint lengths, labelled training set (`pits_within_k`).
4. **Train (MLlib):** Curated → Models. Degradation regressor and pit-within-k classifier, evaluated on held-out 2025 races, saved as versioned PipelineModels.
5. **Emulate + ingest:** Raw → `f1.ingest`. The emulator merges all datasets of one race into event-time order and releases them at `speed_factor`; laps are released at lap end, which is when they'd be known live. Ingest sends each data point unchanged as one JSON message.
6. **Stream job 0:** `f1.ingest` → standardize → Avro → `f1.session`, `f1.car`, `f1.pos`, `f1.laps`, `f1.track_status`, `f1.race_control`, `f1.weather`, and a copy of everything job 2 needs to `f1.race_events`. Unparseable messages go to `f1.ingest.dlq`.
7. **Stream job 1:** `f1.car` + `f1.pos` + `f1.laps` → per-lap car telemetry → `f1.car_telemetry` and `f1.race_events`.
8. **Stream job 2:** `f1.race_events` → race state → models → `f1.recommendations`, `f1.alerts`, Cassandra.
9. **Archive:** Kafka Connect HDFS sink lands `f1.ingest` in the raw live log (JSON) and `f1.recommendations`/`f1.alerts` in Archive (Parquet, registered in the metastore) for post-race evaluation (FR7).
10. **Present:** the backend consumes `f1.recommendations`/`f1.alerts` and pushes them over WebSocket; history and the initial page load come from Cassandra.

## 4. Components: what, why, and what it costs

### 4.1 Live source emulator + Ingest
- **What:**
  - *Emulator:* Python process; reads one race from Raw CSV, merges the datasets into event-time order, and releases each row after `Δt / speed_factor`. It plays the role of the live source.
  - *Ingest:* Python Kafka producer; wraps each row, unchanged, with its dataset name and `session_id`, and produces it as JSON to `f1.ingest`.
- **Why emulate instead of reading the source live:** FastF1's live timing only works during a real session, and we need to replay past races on demand. The emulator is the only part that wouldn't exist with a live source: if we could read the source directly, Ingest and everything downstream would stay as they are.
- **Why read Raw, not Standardized:** a real feed delivers raw data, so the live path has to do its own standardization. Reading Raw keeps the emulation honest. It also suits the access pattern: the emulator wants whole rows in time order, which a row format (CSV) gives directly.
  - **What it costs:** standardization runs in two places (batch and stream job 0). That's only safe because both use the same function (4.5).
- **Why one message per data point:** ~175 messages/s per race at 1x (~7,000/s for four races at 10x) is far below what one Kafka broker handles. The producer batches small messages into one request (`linger.ms` ≈ 10–20, `compression.type=lz4`), so overhead is paid per request, not per message. It also lets `f1.ingest` be keyed per driver, so stream job 0 is parallel per driver from the first hop.
- **Why custom instead of Kafka Connect:** Connect copies data as fast as possible; we need **timed** release in event-time order across six datasets. That's the whole "simulate streaming" requirement.
- **Keys:** `session_id:driver` for per-driver datasets (car, pos, laps); `session_id` for session-wide ones (ordering is only guaranteed within a partition, Lecture 3).
- **Costs:** single processes, not HA. Allowed by the spec, and a crash only means restarting the replay. At high speed factors they're the throughput ceiling → run one emulator per race.

### 4.2 Kafka (+ Schema Registry)
- **What:** 3 brokers in KRaft mode, `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all` + idempotence.
- **Why:** decouples Ingest, stream jobs, archiver and UI (each reads independently). Keeps the log, so a crashed Spark job can re-read from the offsets stored in its checkpoint (4.4), and the replay can be re-read. That's the "replayable source" half of exactly-once (Lecture 4).
- **Why RF=3 / min ISR=2:** survives one broker loss and still accepts writes (Lecture 3: "factor 3 survives one machine and still leaves a spare").
- **Partitions** = the cap on consumer parallelism (Lecture 3):

| Topic | Key | Rate per race (1x) | Partitions |
|---|---|---|---|
| `f1.ingest` | session:driver, or session for session-wide data | ~175/s | 12 |
| `f1.ingest.dlq` | as `f1.ingest` | ~0 (only bad input) | 3 |
| `f1.car` | session:driver | ~85/s | 12 |
| `f1.pos` | session:driver | ~90/s | 12 |
| `f1.laps` | session:driver | ~0.25/s | 6 |
| `f1.track_status`, `f1.race_control`, `f1.weather` | session | rare / 1 per min | 3 |
| `f1.car_telemetry` | session:driver | ~0.25/s | 6 |
| `f1.recommendations` | session:driver | ~0.3/s | 6 |
| `f1.alerts` | session | rare | 3 |
| `f1.session` | session | 1 per replay | 3 |
| `f1.race_events` | session | ~0.6/s (laps, telemetry summaries, session-wide events) | 3 |

- **Retention:** 7 days (Kafka default) on all topics. Inputs can be regenerated by replaying; history lives in Cassandra and HDFS.

#### Topic specification

Common conventions:
- `session_id` = `<year>_<round>_<session>`, e.g. `2024_05_R`.
- `replay_id` = one replay of a session (the emulator gives each run a new one), in every message and key: two replays of one race must not share keys or state. Wherever the tables below say "session" as a key, it is the `replay_id`. In batch data `replay_id = session_id`.
- `driver` = car number as string (FastF1 convention), e.g. `"44"`.
- `ts` = event time, Avro `timestamp-millis` in UTC (from FastF1 `Date`, not the inaccurate `Time`).
- Durations are `long` milliseconds; nullable fields are Avro unions `["null", T]`.

**Raw topics** (produced by Ingest, no registered schema):

| Topic | One message = | Content | Consumed by |
|---|---|---|---|
| `f1.ingest` | one FastF1 row of any dataset | JSON `{"dataset": "car", "session_id": "2024_05_R", "row": {...}}`, where `row` holds the columns exactly as the source delivers them. Schema on read (Lecture 5): types are applied in job 0, not here | Job 0, Connect |
| `f1.ingest.dlq` | one `f1.ingest` message job 0 couldn't parse | the original message + error reason | Debugging |

**Input topics** (produced by stream job 0 from `f1.ingest`, one message per FastF1 row):

| Topic | One message = | Fields | Consumed by |
|---|---|---|---|
| `f1.car` | one car telemetry sample (~every 240 ms per car) | `session_id, driver, ts, speed` (km/h), `rpm, gear, throttle` (0–100; 104 = invalid), `brake` (bool), `drs` (int code) | Job 1 |
| `f1.pos` | one position sample (~every 220 ms per car) | `session_id, driver, ts, x, y, z` (1/10 m), `status` (OnTrack / OffTrack) | Job 1 (corner detection, off-track) |
| `f1.laps` | one completed lap of one driver, sent at lap end | `session_id, driver, lap_number, ts` (lap end), `lap_start_ts, lap_time_ms?, sector1_ms?, sector2_ms?, sector3_ms?, speed_i1?, speed_i2?, speed_fl?, speed_st?, compound` (SOFT/MEDIUM/HARD/INTERMEDIATE/WET/UNKNOWN), `tyre_life, fresh_tyre, stint, position?, track_status` (codes seen during the lap), `is_accurate, pit_in, pit_out` | Job 1 (lap boundaries), Job 2 |
| `f1.track_status` | one track status change | `session_id, ts, status` (1 clear, 2 yellow, 4 SC, 5 red, 6 VSC, 7 VSC ending), `message` | Job 2 |
| `f1.race_control` | one race control message | `session_id, ts, category` (Flag/Drs/CarEvent/Other), `message, flag?, scope?, sector?, driver?, lap?` | Job 2 (e.g. pit exit closed, penalties) |
| `f1.weather` | one weather reading (1 per minute) | `session_id, ts, air_temp, track_temp` (°C), `humidity` (%), `pressure` (mbar), `rainfall` (bool), `wind_speed` (m/s), `wind_direction` (°) | Job 2 |

`pit_in`/`pit_out` are needed so job 2 knows a stop happened (reset stint state) and for evaluation. They are **never model inputs** (that would leak the answer).

| `f1.session` | one replay starting | `session_id, ts` (t0), `year, round, circuit_key, event_name` | Job 2 (race length and pit loss depend on the track) |

**Derived topics** (produced by stream jobs 0, 1 and 2):

| Topic | One message = | Fields | Produced by → consumed by |
|---|---|---|---|
| `f1.car_telemetry` | telemetry summary of one lap of one driver | `session_id, driver, lap_number, ts` (lap end), `n_samples` (data quality), `top_speed, min_corner_speed_avg` (mean of minimum speed in slow corners), `full_throttle_pct, braking_pct, lockup_count` (brake + sudden speed drop), `traction_index` (throttle vs. acceleration out of slow corners), `off_track_count` | Job 1 → Job 2 |
| `f1.recommendations` | the current recommendation for one driver, sent after each of their laps and on race-wide events | `session_id, driver, lap_number, ts, action` (STAY_OUT / WINDOW_OPEN / BOX_NOW), `pit_prob_k` (probability of pitting within k laps), `laps_to_window?, degradation_s_per_lap, degradation_vs_field, rejoin_position?, rejoin_car_ahead?, rejoin_car_behind?, suggested_compound?, reason` (short text: which signal triggered it), `model_version` | Job 2 → backend/UI, Connect (+ written to Cassandra) |
| `f1.race_events` | one event job 2 needs: a lap, a lap's telemetry summary, or a session-wide event | `replay_id, session_id, kind, ts`, plus one optional field per kind (`session, laps, track_status, weather, race_control, car_telemetry`) holding that topic's record, so the topic stays fully typed | Jobs 0 and 1 → Job 2 |
| `f1.alerts` | one race-wide event that changes pit decisions | `session_id, ts, type` (SC_DEPLOYED / VSC_DEPLOYED / RAIN_STARTED / PIT_EXIT_CLOSED / ...), `drivers_affected` (array: e.g. cars for which a stop is now cheap), `message` | Job 2 → backend/UI, Connect |

- **Costs:** three more machines to run; ordering only within a partition (fine, because everything that needs ordering shares a key); at-least-once by default, so consumers and sinks must tolerate duplicates.

### 4.3 Avro + Schema Registry
- **Why:** one schema per topic, registered once; messages carry only a schema ID (Lecture 2). Producers and consumers can be deployed independently, and adding a field (e.g. a new telemetry channel) is a compatible change.
- **Where it starts:** at stream job 0. `f1.ingest` is deliberately schemaless (raw, as a live source would deliver it); every topic after it is Avro.
- **Why Avro over Protobuf** (both are compact binary formats with schemas and schema evolution, and both work with the Schema Registry):
  - Covered in the course, and the Hadoop ecosystem uses it natively: Spark has built-in `from_avro`/`to_avro`, and Kafka Connect's AvroConverter → HDFS Parquet sink is the exact pipeline in Lecture 3.
  - No code generation: schemas are JSON and read at runtime, which suits a Python stack. Protobuf needs `.proto` files compiled to classes (and descriptor files for Spark's `from_protobuf`).
  - Slightly smaller messages: Avro writes no field tags, because the reader uses the writer's schema.
  - **What we give up:** Protobuf's generated, strongly typed classes and its ability to decode a message without the writer's schema (field numbers are in the message). With Avro, every consumer depends on the registry to look up the writer's schema.
- **Costs:** one more service (the registry); not human-readable when debugging; Spark's `from_avro`/`to_avro` don't handle the registry's 5-byte header out of the box, so job 0 must add it when writing and jobs 1–2 strip it when reading. That's an implementation risk to test early.

### 4.4 HDFS data lake
- **What:** NameNode HA (active + standby, JournalNode quorum, ZooKeeper failover), DataNodes with replication 3.
- **Why:** scalable, HA storage that is required by the spec; Spark tasks run where the blocks are (data locality, Lectures 2 and 4); holds raw data, curated tables, models, the raw live log and streaming checkpoints in one place.
- **Why the checkpoints live here:** Spark doesn't use Kafka's committed consumer offsets for recovery. Each stream job's checkpoint holds the offsets of every micro-batch, which batches are committed, the watermark, and the operator state (job 1's join buffer, job 2's per-race state). A restarted driver can come up on another node, so the checkpoint must be on shared, fault-tolerant storage, and HDFS is already there.
- **Why zones:** Raw keeps the original data, so a bug in standardization can be fixed and re-run without downloading again (FastF1 needs auth and is rate-limited). Curated is what the training jobs and analysts read.
- **Why Landing is merged into Raw:** in Lecture 2, Landing is a temporary area where data arrives unvalidated from a source we don't control, and Raw holds the validated copy. Our only source is our own downloader, which has each session fully in memory before writing, so it can validate first and write straight to Raw. A separate Landing zone would be a copy with no job of its own.
  - **What we give up:** the rejected originals are not in Raw. Quarantine keeps them with the reason, so they can be re-checked if the validation rules change.
- **Format per zone, and whether the access pattern fits it:**

| Zone / data | Format | Read by | Access pattern | Fit |
|---|---|---|---|---|
| Raw | CSV/JSON as FastF1 delivers it | Standardize job, emulator | Standardize: read once, everything. Emulator: whole rows of one race in time order | **Good**: a row format suits both |
| Raw live log (Connect sink of `f1.ingest`) | JSON | Re-processing, debugging | Read rarely, everything | Format doesn't matter |
| Standardized: laps (~30 columns) | Parquet | Curate job, training | A few columns (lap time, tyre life, compound, pit times) over all seasons | **Good**: column pruning |
| Standardized: car/pos (6–8 narrow columns) | Parquet | Curate job (historical lap features) | Most columns, filtered by session/driver/time | **Medium**: little to prune, but strong per-column compression (gear, brake, DRS repeat a lot) and row-group statistics skip data outside the filter |
| Curated: feature/training tables | Parquet | MLlib training, evaluation | Selected feature columns over many rows | **Good** |
| Archive (Connect sink) | Parquet | Post-race evaluation | Few columns (driver, lap, action, actual pit lap) | **Good** |

- **Costs:** NameNode memory limits the number of files, so we avoid small files (compact the Connect sink output); not suited to low-latency random reads, which is why the UI doesn't read from HDFS.

### 4.5 Stream job 0: standardize → Avro
- **What:** Structured Streaming; reads `f1.ingest`, parses each message by its `dataset`, applies the **standardization function shared with the batch job** (types, UTC `Date`, `session_id`), encodes Avro with the registry header, and writes each dataset to its own topic. Messages that fail to parse go to `f1.ingest.dlq` instead of crashing the job or being dropped silently (Quarantine, in motion). Trigger ≈ 200 ms.
- **Why Spark:** the live data arrives raw, so it must be standardized exactly as the training data was. Writing the logic once as a DataFrame function and using it in both batch and stream (Structured Streaming uses the same DataFrame API, Lecture 4) is the only way to guarantee that. It's the same training/serving-skew argument as in 4.9. Spark also makes the job HA.
- **Alternatives considered:**
  - *Kafka Streams / ksqlDB:* per-record, so lower latency than a micro-batch, but the standardization would be written a second time in Java or SQL, which brings the skew risk back. It's also another framework to run.
  - *Plain Python consumer → producer:* quick to write, but HA and exactly-once (Kafka transactions) would have to be built by hand.
  - *Standardize in Ingest:* defeats the point of emulating a raw source.
- **Stateless:** no aggregations, so its checkpoint holds only offsets and commits.
- **Costs:** an extra Kafka hop and micro-batch before jobs 1 and 2 (~0.2–0.5 s, see section 6). Spark's Kafka sink is at-least-once, so a restart can write a micro-batch twice: jobs 1 and 2 drop duplicates in their state (a sample is identified by driver and time, a lap by its number).

### 4.6 Stream job 1: telemetry → per-lap car telemetry
- **What:** Structured Streaming; **per-driver state** (`applyInPandasWithState` keyed by replay + driver) buffers that driver's car and position samples. A lap is summarised once the driver's telemetry has passed the lap's end; one driver's samples are in order within their Kafka partition, so nothing earlier can still arrive. Aggregates per lap: min corner speed, full-throttle %, traction proxy, lock-up count, top speed, off-track count. Writes `f1.car_telemetry` and `f1.race_events`.
- **Why:** this is the high-volume path (~175 events/s per race at 1x), so it's where the scaling argument lives. The work is partitioned by driver, so it parallelises across executors.
- **Why not a stream-stream interval join with watermarks** (the first plan): a Spark watermark is one value per query, the maximum event time seen minus the delay. Tested on Spark 3.5.3: with a 2024 race running, a replay of a 2021 race was dropped completely, without an error, and so was a second replay of the same race. A watermark also only releases an aggregate once it has passed it, so per-lap features came out 5+ minutes of event time late.
- **What the state costs:** at most 20 minutes of samples per driver (about 10 MB per race). If a car's position data lags its car data by more than 5 minutes, the lap is summarised without it.
- **Costs:** we write the duplicate and lateness handling ourselves, and Python state is slower than Spark's built-in operators.

### 4.7 Stream job 2: race state → recommendations
- **What:** reads `f1.race_events`, **grouped by replay**, with stateful processing (`applyInPandasWithState`). Applies the MLlib models and the pit-loss table inside the streaming query and writes to Kafka (and Cassandra). Trigger ≈ 500 ms.
- **Why one input topic:** reading the six source topics meant 24 partitions per micro-batch; `f1.race_events` has 3. Keyed by replay, one race's events also stay in the order they were produced. Costs: laps and session-wide events are stored twice in Kafka (they are a tiny share of the volume).
- **Why scoring inside the query, not in `foreachBatch`:** Spark then builds the MLlib plan once when the query starts, instead of in every micro-batch. Measured together with the single topic: median latency 2.2 s → 1.2 s.
- **Recommend first, refine later:** every feature is computed as of a moment, from events at or before it. When the lap's telemetry, or any late event, arrives, the rows it changes are sent again with the same key, and consumers upsert. So the final output doesn't depend on how topics interleave (reproducibility), and training (curate runs the same code) can't see the future.
- **Why keyed by session, not driver:** with per-driver keys, each state can only see its own driver's events. Several outputs need the **whole field**:
  - rejoin position if pitting now = this driver's race time + pit loss compared with every other driver's race time;
  - gap to the car behind/ahead (undercut threat) needs the neighbours' lap end times;
  - SC/VSC, rainfall and weather apply to all drivers, so with per-driver keys they would have to be copied to 20 keys;
  - "degradation rate compared with the field" needs all drivers' rates.
- **Alternatives considered:**
  - *Per-driver state + session events copied to each driver key:* parallel per driver, but still can't compute rejoin position or gaps.
  - *Two stages (per-driver scoring → Kafka → per-race combine):* per-driver parallelism for the model scoring, but an extra Kafka hop and micro-batch (+0.5–1 s), which threatens the 2 s target.
  - *Per race (chosen):* one stage, all information in one place. Per-race volume after job 1 is tiny (under 1 event/s: ~0.25/s lap events, ~0.25/s car telemetry, plus occasional session events), so one state per race is cheap.
- **Fast path:** a track status change to SC/VSC, or rainfall, emits an alert in the same micro-batch (≤ 1 s target).
- **Costs:** parallelism is per race, not per driver. That's fine for the workload and scales with concurrent races, but it's a deliberate limit worth stating in the report.

### 4.8 Cassandra (serving database)
- **What:** 3+ nodes, RF=3, writes and reads at `QUORUM` (R + W > N gives consistent reads, Lecture 5).
- **Tables** (`jobs/f1pit/cassandra/schema.cql`): `recommendations((replay_id, driver), ts DESC, trigger)`: one partition per driver per replay, newest first, one row per recommendation (a refinement overwrites its row); `latest_by_replay((replay_id), driver)` for the field overview and a client connecting mid-race; `alerts((replay_id), ts DESC, type)`; `replays`.
- **Written by:** two extra streaming queries in job 2's application that read `f1.recommendations` and `f1.alerts`. Kafka gets the recommendation first, so a slow database write can't delay the live push.
- **Newest event wins:** every row is written with a Cassandra write timestamp derived from its event time (+1 µs for a refinement). Cassandra keeps the value with the highest write timestamp, so a retried micro-batch, or a late refinement of an older lap, can't overwrite newer state in `latest_by_replay`. Tested with the Spark connector's per-row `writetime` option.
- **Why Cassandra over MongoDB:**
  - **Write-heavy, append-like time series with known queries** ("latest for this race", "history for this driver in this race"). That's exactly Cassandra's partition key + clustering order model.
  - **Masterless:** losing a node doesn't pause writes. A MongoDB replica set has to elect a new primary first (seconds without writes), which hurts during a live race.
  - **Writes are upserts** keyed by (session, driver, lap), so Spark's at-least-once retries simply overwrite. That's the idempotent sink we need.
  - Mature Spark connector.
- **What we give up:** no ad-hoc queries or joins, and queries must name the partition key. MongoDB's flexible documents and secondary indexes would make exploratory queries easier. We don't need that, because exploration runs in Spark over HDFS; the database only serves the UI and evaluation.

### 4.9 Spark batch: standardize, Spark SQL, MLlib + Hive metastore
- **Standardize (Spark):** Raw → Standardized. The transformation is a DataFrame function shared with stream job 0 (4.5); only the reading differs (CSV files here, JSON messages there).
- **Relation to stream job 1:** both compute per-lap telemetry features, but on different data and for different purposes. The batch job computes them for **all historical laps** (2018–2025) so the models have training data; job 1 computes them **live** for the race being replayed so the models can be applied. The model only works if both produce identical features, so the feature logic is written **once** as a DataFrame function and used by both (Structured Streaming uses the same DataFrame API as batch, Lecture 4). Otherwise the live features drift from what the model was trained on (training/serving skew).
  The batch job also produces things job 1 doesn't: labels (`pits_within_k`), fuel-corrected lap deltas, pit-lane loss per track, and baseline stint lengths.
- **Spark SQL:** builds the Curated tables. DataFrames let Catalyst prune columns and push filters into Parquet (Lecture 4).
- **MLlib (`pyspark.ml`):** GBT regressor (degradation), GBT/random forest classifier (pit-within-k), compared with the stint-length baseline.
- Models are saved to HDFS and loaded by stream job 2 at startup; retraining is an offline step between races.
- **Hive metastore (Decided):** Spark SQL runs with `enableHiveSupport()` and uses the metastore as its table catalogue. The `standardized.*`, `curated.*` and `archive.*` tables have names and recorded partitions, so jobs read `spark.table("standardized.laps")` instead of hard-coded paths. Kafka Connect registers the archive tables itself (`hive.integration=true`). Lecture 5: the metastore is "the part of Hive that outlived Hive"; Trino or Hive could read the same tables later.
  - **Why not Hive as the engine:** Hive runs on Tez, which needs YARN, and nothing else in the design uses YARN. HiveQL also can't share the standardization code with stream job 0, which would bring back the skew problem.
  - **Costs:** a metastore service plus its relational database (e.g. Postgres). If that database isn't HA, it's a single point of failure for **batch** jobs; the stream jobs read Kafka and don't depend on it. Files written outside Spark and Connect need their partitions registered (`MSCK REPAIR TABLE`).

### 4.10 Kafka Connect HDFS sink
- **What:** two sinks:
  - `f1.ingest` → raw live log, as JSON. The topic has no schema, so it can't be written as Parquet; it's raw data and is stored raw, like the Raw zone.
  - `f1.recommendations`/`f1.alerts` → Archive, as Parquet, registered in the metastore.
- **Why:** archives the stream into HDFS with configuration, not code (Lecture 3). The archive is needed to compare recommendations with what teams actually did (FR7); the actual pit laps come from the Standardized laps of the same race.
- **Costs:** one more cluster of workers; flush size must be tuned to avoid small files.

### 4.11 Backend + dashboard
- **What:** FastAPI backend (`jobs/dashboard`) with one Kafka consumer on `f1.recommendations`/`f1.alerts` → WebSocket → dashboard (field overview, alert banner, driver history). The consumer starts at the end of each partition without committing offsets, because every backend instance must see every message. Initial load and history come from Cassandra; the page opens the WebSocket before loading the snapshot, so nothing is lost in between, and applies the same "newest event wins" rule as the database.
- **Why both Kafka and the database:** Kafka gives the live push with no polling; Cassandra gives state to a client that connects mid-race.
- **Costs:** not HA (allowed by the spec).

### 4.12 Deployment: Kubernetes (Decided)
- **What:** everything runs on the course's Kubernetes cluster (microk8s, namespace `bd-gr-01`).
  - *Stateful services* (HDFS, JournalNodes, ZooKeeper, Kafka, Cassandra, Postgres): StatefulSets with a headless Service (stable per-pod DNS names) and a volume per pod, kept when the StatefulSet is deleted.
  - *Stateless services* (Schema Registry, Kafka Connect workers, Hive metastore, dashboard): Deployments.
  - *Runs to completion* (topic creation, the batch jobs, one replay of emulator + Ingest): Jobs.
- **Spark runs in its native Kubernetes mode** (`--master k8s://https://kubernetes.default.svc`), not as a standalone master and workers:
  - Each stream job's driver is a Deployment with one replica, in client mode. The driver asks the Kubernetes API for its executor pods, which run the same `f1pit` image. A headless Service per driver gives executors a stable address to reach it (`spark.driver.host`).
  - The executors are owned by the driver pod (`spark.kubernetes.driver.pod.name`), so when the driver pod is deleted Kubernetes deletes its executors too. When only the driver process crashes, Kubernetes restarts it in the same pod; the old executors lose their driver and exit, and the new driver starts fresh ones.
  - Batch jobs run the same way, as Jobs.
  - Manifests: `services/spark-jobs/` (stream jobs 0–2, the driver's account and role).
  - A ServiceAccount, Role and RoleBinding let the driver create and delete pods, Services and ConfigMaps in the namespace. Checked: the namespace's service account may create all three, plus roles and rolebindings.
- **Why Kubernetes:**
  - Restarting the driver: standalone can't restart a Python driver (`--deploy-mode cluster --supervise` doesn't support Python), so a crashed stream job would stay down. A Deployment is restarted by Kubernetes, and the job resumes from its HDFS checkpoint (section 5).
  - No master to make HA: Kubernetes schedules the executors, so the standalone master and its ZooKeeper standby aren't needed. ZooKeeper is then only used for NameNode failover.
  - Each job gets the executors it asks for (`spark.executor.instances`, cores, memory). In standalone the first application takes every free core unless each job sets `spark.cores.max`.
  - Drivers and executors share one image, so the Kafka, Avro and Cassandra connectors and the Python packages always match.
  - The course exercises and the university cluster use Kubernetes. On plain VMs we would handle restarts, placement and networking ourselves.
- **What it costs:**
  - The cluster has one node, so "survives the loss of a node" can only be shown as a pod being lost (delete a pod; nothing is lost). Losing the machine or its disk loses everything. The report has to say so.
  - Executor pods are started per application, which adds a few seconds when a job starts, and again after a driver restart.
  - A headless Service per driver, and permissions (the Role) for the driver to create pods.
  - No data locality: executors and DataNodes are different pods, so every HDFS read goes over the network. The report shouldn't claim locality.

## 5. High availability: where the single points of failure are

| Component | Failure | What happens | Tactic (Bass et al.) |
|---|---|---|---|
| Kafka broker | 1 of 3 down | Partition leaders re-elected from in-sync followers; writes continue (min ISR 2) | Redundant spare, heartbeat |
| HDFS NameNode | active down | Standby takes over via ZooKeeper failover; JournalNodes hold the edit log | Redundant spare, state resync |
| HDFS DataNode | 1 down | Blocks read from the other 2 replicas, re-replicated | Redundant spare, repair |
| Spark executor | down | Lost partitions recomputed from lineage | Rollback / retry |
| **Spark driver** | down | **Job is gone** (Lecture 4). Mitigation: each stream job's driver runs as a Kubernetes Deployment (client mode, Spark's Kubernetes mode, see 4.12), so Kubernetes restarts it, on another node if needed. The old executors exit without their driver, and the new driver starts new ones. The restarted job reads the offsets and state from its checkpoint on HDFS and re-reads those offsets from Kafka. Spark's own restart (`--deploy-mode cluster --supervise`) isn't an option: it only exists in standalone mode, and not for Python applications. Tested: SIGKILL of jobs 1 and 2 mid-race, restart, identical output | Escalating restart, state resync |
| Spark master | — | None: in Spark's Kubernetes mode the Kubernetes control plane schedules executors (4.12) | — |
| Hive metastore | service or database down | Batch jobs can't resolve table names; stream jobs are unaffected. Mitigation: two stateless metastore instances, Postgres with a standby replica | Redundant spare |
| Cassandra node | 1 of 3 down | QUORUM (2 of 3) still met; no failover needed | Redundant spare, voting |
| Emulator, Ingest / UI | down | Restart manually; outside HA scope per spec | — |

## 6. Latency budget (lap end → dashboard, target ≤ 2 s)

| Step | Estimate |
|---|---|
| Ingest → Kafka (`acks=all`, `linger.ms` ≈ 10–20) | 20–70 ms |
| Stream job 0 micro-batch (trigger 200 ms + processing) | 0.2–0.5 s |
| Stream job 2 micro-batch (trigger 500 ms + processing) | 0.5–1 s |
| Kafka → backend → WebSocket | 50–100 ms |
| **Total** | **~0.8–1.7 s** |

Telemetry features from job 1 arrive one micro-batch later than the lap event; job 2 recommends from lap-time features first and refines when they arrive (4.7).

Measured on one machine, everything in Docker, one race at 10x, lap end → recommendation in Kafka: median 1.2 s, p95 1.7 s, 99% within 2 s. This needed the HDFS client's retry delay on file close lowered from 400 ms to 20 ms, since checkpoints close several files per batch.

Measured on the cluster (2026-12-04), same race and speed, with job 2 also writing to Cassandra: median 1.7 s, p95 2.3 s, 84% within 2 s, every lap recommended. Per micro-batch: job 0 0.64 s, job 2 0.66 s. Job 2 needed 2 executors × 4 cores: its two Cassandra store queries share the executors with the main query, and on 2 single cores the median was 2.5 s.

## 7. Expected bottlenecks
- **Telemetry state** in job 1: grows with buffered minutes × cars × concurrent races.
- **`f1.ingest` and stream job 0:** every event of every race passes through them. Parallel per driver (12 partitions), so they scale with partitions and executors.
- **Micro-batch floor:** Spark can't go far below a few hundred ms per batch (Lecture 4), and the live path now has two micro-batches in a row. That's fine for 1–2 s targets.
- **Emulator / Ingest:** single process per race.
- **Job 2 per-race parallelism:** by design, see 4.7.
- **Small files** from streaming checkpoints and the Connect sinks, which add load on the NameNode.

## 8. Open decisions
1. ~~Telemetry → lap mapping~~ **Decided:** per-driver state (4.6).
2. ~~Whether job 2 waits for telemetry features~~ **Decided:** recommend first, refine later (4.7).
3. ~~Deployment: Kubernetes vs. Spark standalone + VMs~~ **Decided:** Kubernetes, with Spark in its native Kubernetes mode (4.12).
