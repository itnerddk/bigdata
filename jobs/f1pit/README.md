# f1pit: the pit-stop pipeline

All code of the pipeline in Architecture.md except the downloader (`fastf1/`) and the copy to HDFS (`jobs/hdfs-ingest/`). See `PROGRESS.md` at the repo root for what is done and what was measured.

| Module | Architecture.md | Runs as |
|---|---|---|
| `f1pit/emulator.py` | 4.1 live source emulator | `python -m f1pit.emulator <race dir> --speed 10` |
| `f1pit/ingest.py` | 4.1 Ingest | `... \| python -m f1pit.ingest --bootstrap kafka:9092` |
| `f1pit/topics.py` | 4.2 topics | `python -m f1pit.topics --bootstrap kafka:9092` |
| `f1pit/batch/standardize.py` | 3.2 Raw → Standardized | spark-submit |
| `f1pit/batch/curate.py` | 3.3 Standardized → Curated | spark-submit |
| `f1pit/batch/train.py` | 3.4 Curated → Models | spark-submit |
| `f1pit/stream/job0_standardize.py` | 4.5 stream job 0 | spark-submit |
| `f1pit/stream/job1_telemetry.py` | 4.6 stream job 1 | spark-submit |
| `f1pit/stream/job2_recommend.py` | 4.7 stream job 2 | spark-submit (`--cassandra` adds the store queries) |
| `f1pit/stream/store.py` | 4.8 Cassandra writes | started by job 2 |
| `cassandra/schema.cql` | 4.8 tables | `cqlsh -f` |
| `../dashboard` | 4.11 backend + dashboard | its own image |

Code that batch and stream share, so the two can't drift apart:

- `schemas.py`: every dataset and topic, from which the Avro schemas and the standardization are generated
- `standardize.py`: Raw strings → typed rows (batch job and job 0)
- `telemetry.py`: telemetry → per-lap features (curate and job 1)
- `race_state.py`: the race as of any moment → feature rows (curate and job 2)
- `models.py`, `strategy.py`: model inputs, scoring and the advice (train and job 2)

## Images

- `Dockerfile`: the Spark jobs, on `apache/spark:3.5.3` like `services/spark/spark.yaml` (Python 3.8)
- `Dockerfile.source`: emulator, Ingest and topic creation
- `Dockerfile.test`: the tests, in the same image as the jobs

## Run it without the cluster

```sh
docker build -t f1pit:dev . && docker build -f Dockerfile.test -t f1pit-test:dev .
docker run --rm --hostname box --add-host box:127.0.0.1 -v "$PWD:/src:ro" f1pit-test:dev   # tests

python3 -I tools/fetch_races.py .data/raw         # all races, timing only (44 MB); add --telemetry for ~19 GB
tools/local_stack.sh up                           # HDFS, Kafka, Schema Registry, Cassandra in Docker
tools/local_stack.sh batch <raw dir>              # standardize, curate, train v1
tools/local_stack.sh jobs                         # stream jobs 0-2
tools/local_stack.sh dashboard                    # http://localhost:8000
tools/local_stack.sh replay <race dir> 10         # replay one race at 10x
tools/local_stack.sh down
```

Training needs races from the training, validation and test seasons (`config.py`). A replay needs a race with `car_data/` and `pos_data/`.

## Run it on the cluster

Stream jobs 0–2: `services/spark-jobs/` at the repo root (Spark's Kubernetes mode; see its README for the image and what must run first).
