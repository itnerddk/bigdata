# Service configs: findings

Review of what is in `services/` (as of 2026-11-19, branch `ai`), checked against [Architecture.md](../Architecture.md) and [Definition.md](../Definition.md).

## Summary

Two of the architecture's components have a manifest: **HDFS** and **Spark**. Both are plain Kubernetes YAML for the course microk8s cluster (namespace `bd-gr-01`, taken from the kubeconfig in the repo root). Both are single-master starter setups that run; neither meets the HA design in Architecture §4.4 and §5 yet. HDFS also has far too little storage for the dataset. Kafka, Schema Registry, Kafka Connect, Hive metastore, Cassandra, ZooKeeper and the app components (emulator, ingest, backend) have no config yet.

The manifests take open decision §8.3 (Kubernetes vs. Spark standalone on VMs) as half-made: Spark **standalone running inside Kubernetes**. That combination has a problem for PySpark driver HA (see S1 below), so it is worth settling §8.3 before more is built on it.

**Update 2026-11-23:** §8.3 is decided: Kubernetes, with Spark in its native Kubernetes mode (Architecture §4.12). That resolves S1 and S2, and the core-grabbing part of S3. `spark/spark.yaml` (standalone master + workers) is replaced by `spark-jobs/`: a ServiceAccount/Role for the drivers and a Deployment per stream job, built on the `f1pit` image, which also resolves S4. Not applied yet: they need the image pushed and Kafka, the Schema Registry and Cassandra on the cluster.

| Architecture component | Manifest | State |
|---|---|---|
| HDFS (NameNode HA, JournalNodes, ZK failover, DataNodes RF=3) | `hdfs/` | 1 NameNode, 3 DataNodes, **no HA**. H2–H5 and H7 fixed in the files (not yet applied to the cluster) |
| Spark cluster (HA master, cluster-mode drivers) | `spark/spark.yaml`; replaced by `spark-jobs/` | old: 1 master, 4 × (1 core, 1 GiB) workers, **no HA**, no connectors. New: Spark's Kubernetes mode, stream jobs as Deployments, batch as a Job; validated (dry run), not yet run |
| Kafka, 3 brokers, KRaft | `kafka/kafka.yaml`, `kafka/topics-job.yaml` | written; deployed 2026-11-23, evicted by the node's disk pressure, scaled to 0 |
| Schema Registry | `kafka/schema-registry.yaml` | written; deployed, scaled to 0 with Kafka |
| Kafka Connect + HDFS sink | none | missing |
| Hive metastore + Postgres | none | missing |
| Cassandra, 3 nodes, RF=3 | `cassandra/cassandra.yaml`, `cassandra/schema-job.yaml` | written, validated (dry run), not deployed |
| ZooKeeper (NameNode failover) | none | missing |
| Emulator, Ingest, backend + dashboard | `jobs/hdfs-ingest/spec.yaml` only | HDFS ingest ran: races in `/races`. Emulator/Ingest and dashboard missing (not HA-scoped) |
| Image registry (not in the architecture) | `registry/` | running; images `localhost:32500/*`, pull secret `registry-pull` |

## Cluster facts (checked 2026-11-19)

- **The cluster has a single node** (`leftover`, microk8s v1.35). Every pod runs on it, and the only StorageClass is `hostpath`, so all volumes sit on one disk. Replication 3, three Kafka brokers or Cassandra RF 3 therefore protect against a *pod* failing, but not against the machine or its disk failing. The HA design is correct, but this cluster can only demonstrate it as pod failover (kill a pod and show nothing is lost). The report should say so.
- **No resource quota** on namespace `bd-gr-01`. The node's data disk has 5.8 TB free. `hostpath` doesn't enforce PVC sizes, so a PVC's `storage` request is a label, not a limit.
- **StorageClasses don't allow volume expansion**, so a PVC's size can only change by deleting and recreating it.
- **On 2026-11-23 the node's root disk filled up** (1.1 GB free of 210 GB; 52 GB of it images, 15 GB the `observability` namespace's pod storage). The kubelet set the `disk-pressure` taint at 12:02 UTC: no new pods are scheduled and some are evicted. Our PVCs are on `/data`, a separate disk, so HDFS data is not affected. Only a cluster admin can free the root disk.
- On 2026-11-17 the cluster DNS was briefly down. DataNodes and Spark workers crash-looped (~70 restarts) because they couldn't resolve `namenode`/`spark-master`, then recovered by themselves. Our configs didn't cause it.

## What exists

### `hdfs/configmap.yaml`: ConfigMap `hadoop-config`
Environment variables in the format the `bde2020/hadoop-*` images turn into `*-site.xml` (`CORE_CONF_fs_defaultFS` → `fs.defaultFS`, `___` → `-`).
- `fs.defaultFS = hdfs://namenode:9000`
- WebHDFS on, permissions off, static user `root`, the DataNode registration hostname check off (needed on k8s, where pod IPs have no reverse DNS).
- Snappy codec.
- A full **YARN** and **MapReduce** block: ResourceManager, history server, 16 GB / 8 vcore NodeManager, MR memory settings. It is copied from the bde2020 docker-compose template and doesn't apply here (see H5).

### `hdfs/namenode.yaml`: StatefulSet `namenode` (1 replica) + Service
- Image `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` (Hadoop 3.2.1).
- Ports 9870 (web UI) and 9000 (RPC), 1 GiB PVC at `/hadoop/dfs/name`, `CLUSTER_NAME=test`.
- The image formats the NameNode on first start when the volume is empty.

### `hdfs/datanodes.yaml`: StatefulSet `datanode` (3 replicas) + Service
- Image `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8`.
- Waits for `namenode:9870` (`SERVICE_PRECONDITION`), 1 GiB PVC each at `/hadoop/dfs/data`.
- `dfs.replication` isn't set, so Hadoop's default of 3 applies. That equals the DataNode count.

### `hdfs/hdfs-cli.yaml`: ConfigMap `hdfs-config` + Pod `hdfs-cli`
- An interactive `apache/hadoop:3` pod whose `core-site.xml` points at `hdfs://namenode:9000`, running as `root`. An init container merges the ConfigMap over the image's default config. Use it with `kubectl exec -it hdfs-cli -- hdfs dfs -ls /`.

### `spark/spark.yaml`: Spark standalone
- `spark-master` Deployment (1 replica, `apache/spark:3.5.3`), ports 7077 (RPC) and 8080 (UI), 250m–1 CPU, 512Mi–1Gi memory.
- `spark-worker` Deployment (4 replicas), each `--cores 1 --memory 1g`, UI on 8081, 0.5–1 CPU, 1Gi–1.5Gi memory.
- `enableServiceLinks: false` is set, so k8s doesn't inject `SPARK_MASTER_PORT=tcp://...` environment variables that would clash with Spark's own. Keep it.
- No Spark config beyond that: no `spark-defaults.conf`, no HDFS/Hive config, no event log or history server.

## Issues in the existing manifests

Ordered by impact. **H** = HDFS, **S** = Spark.

### H1. No NameNode HA (required)
Architecture §4.4 and §5 need an active and a standby NameNode, a JournalNode quorum (3) and ZooKeeper failover controllers. Today there is one NameNode, so losing that pod takes down all of HDFS. That breaks the spec's "storage tolerates the loss of one node". To fix it, a nameservice (`dfs.nameservices`, `dfs.ha.namenodes.*`, `dfs.namenode.shared.edits.dir=qjournal://...`, `dfs.ha.automatic-failover.enabled`, `ha.zookeeper.quorum`) plus JournalNode and ZooKeeper StatefulSets. Clients then use `hdfs://<nameservice>` instead of `hdfs://namenode:9000`. That change touches `configmap.yaml`, `hdfs-cli.yaml` and every Spark/Connect/metastore config. The bde2020 images were not built with HA in mind, which argues for switching images (H6) at the same time.

### H2. Storage is ~2 orders of magnitude too small. **Fixed in the files:** DataNodes 100 Gi, NameNode 5 Gi
Each DataNode has 1 GiB, so with replication 3 there is about **1 GiB usable**. Definition.md puts the data at about 600k car + 650k position rows per race, ~200–250M rows for 2018–2025. A test download of the 2021 Spanish GP race came to **140 MB of CSV** (645k car + 709k position rows). Races alone come to ~25 GB for 2018–2025, and qualifying, which the scraper also downloads, adds more. With ×3 replication plus the Standardized/Curated Parquet, checkpoints and archive, plan for **tens of GB per DataNode**. Check the namespace's storage quota and StorageClass before sizing.

### H3. `persistentVolumeClaimRetentionPolicy.whenDeleted: Delete`. **Fixed:** `Retain` on both StatefulSets
A `kubectl delete -f` of either StatefulSet also deletes its PVCs, which wipes the NameNode metadata or the block data. Raw is expensive to rebuild (F1TV auth, rate limits; Architecture §4.4), so use `Retain` and delete volumes by hand when that is the intent.

### H4. Services are not headless. **Fixed in the files**
Both StatefulSets name a governing Service (`serviceName`), but the Services are ordinary ClusterIP ones. Per-pod DNS names (`namenode-0.namenode`, `datanode-1.datanode`) only exist when the governing Service is headless (`clusterIP: None`). It works today because clients use the `namenode` Service name and DataNodes register by pod IP. NameNode HA (H1) and JournalNodes need stable per-pod addresses, so these Services must become headless, with a separate ClusterIP Service for the NameNode UI if wanted.

### H5. YARN/MapReduce config is dead weight, and partly wrong. **Fixed:** removed; `dfs.replication=3` now set explicitly
Architecture §4.9 decides against YARN. The `YARN_CONF_*` and `MAPRED_CONF_*` entries configure services that aren't deployed. `HADOOP_MAPRED_HOME=/opt/hadoop-3.1.2/` also doesn't match the image, which installs Hadoop 3.2.1. The `hue` proxyuser lines refer to a Hue that isn't deployed. Remove them so the ConfigMap shows the real setup.

### H6. Images: old, unmaintained, and mixed
- The server runs `bde2020/*:2.0.0-hadoop3.2.1-java8`: Hadoop 3.2.1 (2019), and the images haven't been maintained for years.
- The CLI runs `apache/hadoop:3`, an unpinned floating tag, on a different Hadoop line.
- Spark 3.5.3 bundles a Hadoop 3.3.4 client.

Hadoop 3.x clients and servers interoperate, so nothing is broken today. The CLI is now pinned to `apache/hadoop:3.4.1`. and consider moving the cluster to `apache/hadoop:3.x.y` (pinned), especially when redoing it for HA.

### H7. No scheduling or health settings. **Fixed in the files:** requests/limits with a 1 GiB heap, readiness/liveness probes, *preferred* DataNode anti-affinity (required would leave 2 of 3 DataNodes unschedulable on a 1-node cluster)
- No resource requests/limits on the NameNode or DataNodes. The JVM heap then defaults from the node's memory, and the scheduler has nothing to plan with.
- No pod anti-affinity. Two or three DataNodes can land on the same k8s node, so losing one machine can lose every replica of a block, and replication 3 no longer protects against node loss. The same applies to Spark workers and, later, Kafka brokers and Cassandra nodes. Check how many nodes the microk8s cluster has.
- No readiness/liveness probes.
- With exactly 3 DataNodes and replication 3, losing one leaves blocks under-replicated with nowhere to re-replicate them. Architecture §5 says lost blocks are "re-replicated", which needs a 4th DataNode, or the report should state the limit.

### S1. Driver HA doesn't work for PySpark on standalone. **Resolved:** Spark's Kubernetes mode, each driver a Deployment (Architecture §4.12)
Architecture §5 covers the single point of failure (the Spark driver) with "cluster deploy mode with automatic restart" (`spark-submit --deploy-mode cluster --supervise`). **Spark standalone doesn't support cluster deploy mode for Python applications.** The jobs are PySpark (`pyspark.ml`, `applyInPandasWithState`), so on this setup drivers can only run in client mode, wherever `spark-submit` is started, and nothing restarts them. Options:
- **Spark on Kubernetes** (`spark-submit --master k8s://...` or the Spark Operator). The driver is a pod; restart it through a k8s Job/Deployment or the operator's restart policy. It recovers from its HDFS checkpoint as Architecture §4.4 describes. This removes the standalone master and workers entirely, so the master-HA problem (S2) goes away too.
- **Keep standalone, run each driver as a k8s Deployment in client mode** (one pod per stream job, `restartPolicy: Always`). It works, but needs `spark.driver.host` and a headless Service per driver so executors can reach it.

This is open decision §8.3. Settle it before writing job deployment configs.

### S2. Single Spark master. **Resolved:** no master in Spark's Kubernetes mode
Architecture §5 lists a standby master via ZooKeeper (`spark.deploy.recoveryMode=ZOOKEEPER`). There is one master and no ZooKeeper. Running applications keep going if the master dies, but no new application or executor can be scheduled. Not needed if S1 goes the Spark-on-k8s route.

### S3. Capacity: 4 cores / 4 GiB total, and the first app takes everything
- Standalone gives each application **all free cores** unless `spark.cores.max` is set. Starting stream job 0 would take all 4 cores, and jobs 1, 2 and any batch job would wait forever. Every job needs `spark.cores.max` and `spark.executor.cores`/`memory`.
- Even with limits, three always-on streaming jobs plus a batch job on 4 single-core executors is tight. Job 0 alone has 12 input partitions, and the throughput target is ≥ 2,000 events/s at 10x replay. Batch curation over 200M+ rows in 1 GiB executors will spill heavily.
- Memory per worker pod: the worker daemon's default heap is 1 GiB (`SPARK_DAEMON_MEMORY`) and it offers 1 GiB to executors, which also run Python workers for pandas UDFs. All of that sits inside a 1.5 GiB container limit, so expect OOMKills under load. Either raise the limit to well above daemon + executor + Python overhead, or set `SPARK_DAEMON_MEMORY` low (e.g. 256m) and size `--memory` with off-heap and Python overhead in mind.

### S4. The image lacks what the jobs need
`apache/spark:3.5.3` has Spark and Python but none of the following, so a custom image (or `--packages` at submit time) is required:
- `spark-sql-kafka-0-10_2.12:3.5.3` (Kafka source/sink)
- `spark-avro_2.12:3.5.3` (`from_avro`/`to_avro`)
- `spark-cassandra-connector_2.12` (Cassandra sink)
- Python: `pandas`, `pyarrow` (required by `applyInPandasWithState` and pandas UDFs), plus whatever the shared standardize/feature module needs.

A baked image is the safer choice: `--packages` downloads from Maven at every driver start, which slows restarts and fails if Maven is unreachable.

### S5. Spark has no HDFS or Hive config
There is no `core-site.xml`/`hdfs-site.xml` (`HADOOP_CONF_DIR`) and no `hive-site.xml`/`spark.sql.catalogImplementation=hive`. Today jobs would need full `hdfs://namenode:9000/...` paths. After NameNode HA (H1) they *must* have `hdfs-site.xml` to resolve the nameservice. Mount a shared ConfigMap, with the same content as the CLI's, into the master, workers and drivers.

### S6. No data locality
The architecture uses data locality as an argument for HDFS (§2, §4.4). Here Spark executors and DataNodes are separate pods, and DataNodes register by pod IP. Spark will never see a task as `NODE_LOCAL`, and all reads go over the network. Fine for this data volume, but the report shouldn't claim locality unless executors and DataNodes are co-located (same pod or matching hostnames).

### S7. Minor
- No event log or history server, so finished or crashed jobs leave no UI to inspect. Cheap to add: `spark.eventLog.dir=hdfs:///spark-logs` plus a history-server Deployment.
- The `spark-worker` Service load-balances 8081 across 4 pods, so each request lands on a random worker's UI. Use `kubectl port-forward pod/...` instead, or drop the Service.
- Nothing pins Spark's Python version against the version the code is tested with.

## Missing services (from Architecture.md)

Notes on what each one needs, so the next manifests start from the right place:

- **ZooKeeper (3 nodes):** needed by HDFS NameNode failover only (Spark no longer has a master). Kafka runs in KRaft mode and doesn't need it.
- **JournalNodes (3):** HDFS HA shared edit log.
- **Kafka (3 brokers, KRaft):** `default.replication.factor=3`, `min.insync.replicas=2`, plus topic creation for the 11 topics and partition counts in §4.2 (a k8s Job or init script). Brokers need stable per-pod DNS (headless Service) and correct `advertised.listeners`. The Strimzi operator would handle most of this if the cluster allows installing operators.
- **Schema Registry:** single instance is fine; it stores schemas in Kafka (`_schemas` topic, RF 3).
- **Kafka Connect (distributed mode) + HDFS sink:** two connectors, JSON for `f1.ingest` and Avro→Parquet with `hive.integration=true` for recommendations/alerts. Check the connector's licence: as far as I know, Confluent's HDFS 3 sink is a commercial connector, while the older HDFS 2 sink is community-licensed.
- **Hive metastore + Postgres:** the metastore needs the HDFS client config (same ConfigMap as S5) and its Postgres. The architecture's HA mitigation is 2 metastore instances + a Postgres standby.
- **Cassandra (3 nodes, RF 3):** StatefulSet with headless Service, keyspace with `replication_factor: 3`, tables from §4.8. Cassandra wants several GiB of memory per node; check namespace quotas.
- **Emulator, Ingest, backend/dashboard:** plain Deployments or Jobs, not HA.

## Repo hygiene noticed along the way

- ~~**`bd-gr-01-sa-bd-gr-01-kubeconfig.yaml` is in the repo root, untracked and not git-ignored.**~~ Fixed: the root `.gitignore` ignores `*kubeconfig*.yaml` (and `__pycache__/`).
- ~~**The scraper doesn't save laps.**~~ Fixed: [`fastf1/scrape.py`](../fastf1/scrape.py) now writes `laps.csv`. Sessions downloaded before the fix have no `laps.csv`; delete them and download again.
- ~~`download_year(year)` ignores its argument.~~ Fixed. Years are now passed on the command line (`python scrape.py 2018 2019 ...`).
- ~~A failed download left an empty session dir that later runs skipped.~~ Fixed: each session downloads to `<dir>.tmp` and is renamed when complete. A failed session is logged, and the run continues with the next one.
- **The hosted dataset at `https://f1-data.vm1.itnerd.net/` was made with the old scraper and must be re-downloaded.** Every session lacks `laps.csv`. Because of the old hard-coded 2021 schedule, every year has the same 22 folder names as 2021, filled with whatever event FastF1 matched to each name: `2020/qatar_grand_prix` and `2020/saudi_arabian_grand_prix` both contain the 2020 Austrian GP, `2025/russian_grand_prix` contains the 2025 Austrian GP, and events that weren't on the 2021 calendar are missing. Only 2021's folders hold the right events, and those still lack laps.
- The scraper writes to local disk by event name (`data/<year>/<event_name>/<session>`). The architecture expects Raw on HDFS partitioned by `year/round`, with validation and a Quarantine zone. None of that exists yet.

## Suggested order of work

1. ~~Git-ignore the kubeconfig.~~ Done. (The scraper's missing `laps.csv` is fixed; re-download any older sessions.)
2. ~~Settle §8.3 (Spark on k8s vs. standalone), given S1.~~ Done: Spark on Kubernetes.
3. Make HDFS fit for purpose: storage size, `Retain`, headless Services, drop YARN config, then NameNode HA with ZooKeeper and JournalNodes.
4. Build one Spark image with the Kafka/Avro/Cassandra connectors and pandas/pyarrow; add shared Hadoop/Hive config; size executors.
5. Kafka (KRaft, 3 brokers) + Schema Registry + topic creation. This unblocks the emulator → ingest → job 0 path, which Architecture §4.3 calls the riskiest piece to test early (the Avro registry header).
6. Hive metastore + Postgres, Cassandra, Kafka Connect.
