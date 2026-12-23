# Spark jobs on Kubernetes

Spark's Kubernetes mode (Architecture.md 4.12). Each driver runs in a pod in client mode and asks the Kubernetes API for its executor pods, which run the same image. There is no Spark master.

| Path | What |
|---|---|
| `common/` | `f1pit-spark` account (lets a driver create and delete its executor pods, pulls with `registry-pull`), shared `spark-defaults.conf` (mounted at `/etc/spark`), service addresses, executor image |
| `kustomization.yaml`, `job0.yaml`, `job1.yaml`, `job2.yaml` | stream jobs 0–2: per job a driver Deployment and a headless Service (executors → driver) |
| `batch/` | the batch pipeline as one Job: standardize → curate → train |

`services/deploy.sh` runs everything in order (registry, images, Kafka/Cassandra, races, train, stream jobs). The steps by hand:

```sh
services/registry/setup.sh                                 # once: registry + pull secret
docker build -t f1pit:0.1.0 jobs/f1pit && services/registry/push.sh f1pit:0.1.0
kubectl delete job f1-batch --ignore-not-found && kubectl apply -k services/spark-jobs/batch
kubectl logs -f job/f1-batch                               # ends with the model REPORT
kubectl apply -k services/spark-jobs                       # stream jobs
services/replay/replay.sh <race session folder> 10         # one replay at 10x (emulator | Ingest)
```

The replay copies the race folder from your machine into its pod, because the races in HDFS have no telemetry. Get one with `jobs/f1pit/tools/fetch_races.py --telemetry`.

## What must exist first

- **The image** `localhost:32500/f1pit:<tag>` in the group registry (`services/registry`). The tag is in three places: `images` in `kustomization.yaml` and `batch/kustomization.yaml` (drivers), and `F1PIT_IMAGE` in `common/kustomization.yaml` (executors). A new image is a new tag; the pods pull `IfNotPresent`, so reusing a tag won't update them.
- **Batch:** the races in HDFS at `/races` (`jobs/hdfs-ingest/spec.yaml`).
- **Stream jobs:** Kafka with the topics, the Schema Registry, and for job 2 Cassandra with its schema (`services/kafka`, `services/cassandra`), plus the model at `/lake/models/v1`. Without them the drivers fail and Kubernetes keeps restarting them.

## Inspecting

```sh
kubectl get pods -l app=f1-job0                  # a driver
kubectl get pods -l spark-role=executor          # all executors
kubectl logs deploy/f1-job2 | grep "batch"       # micro-batch timings
kubectl port-forward deploy/f1-job2 4040         # Spark UI on http://localhost:4040
```

## How a crash is handled

- **Driver process exits:** a failed query makes the driver exit on purpose (`common.wait`). Kubernetes restarts the container, and the job continues from its checkpoint in `hdfs://namenode:9000/checkpoints/jobN`. The old executors lose their driver and exit by themselves; their pods stay as `Error` until the driver pod is deleted. Executor pod names carry a per-run ID, so they don't clash with the new driver's. Clean up now and then:
  `kubectl delete pod -l spark-role=executor --field-selector=status.phase=Failed`
- **Driver pod deleted or evicted:** Kubernetes deletes its executor pods with it (they are owned by the driver pod), and the Deployment starts a new driver.
- **Executor lost:** the driver asks for a replacement and re-runs its tasks.
- `strategy: Recreate`: an update stops the old driver before starting the new one. Two drivers on one checkpoint would corrupt it.

## Things to know

- `--shuffle-partitions` (jobs 1 and 2) is fixed by the first checkpoint. Changing it means deleting that job's checkpoint, which loses its state.
- Changing anything in `common/kustomization.yaml`'s ConfigMaps renames them (a hash suffix), which restarts all three drivers.
- `services/spark/spark.yaml` (standalone master + workers) is no longer used. Remove it from the cluster with `kubectl delete -f services/spark/spark.yaml` once these jobs run.
