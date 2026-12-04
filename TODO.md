# To do

In order. The first three close gaps against the spec (Definition.md). The rest can be cut if time runs short, as long as the report says so. Tick an item off when done, and record what was measured in PROGRESS.md.

## Required by the spec

- [ ] **NameNode HA** (Architecture.md 4.4 and section 5). The spec requires storage to survive losing a node, and HDFS has one NameNode.
  - [ ] ZooKeeper (3 nodes), only for NameNode failover
  - [ ] JournalNodes (3) for the shared edit log
  - [ ] standby NameNode and failover controllers
  - [ ] clients use `hdfs://<nameservice>`: `HDFS` in `services/spark-jobs/common/kustomization.yaml`, the HDFS ConfigMaps, `jobs/hdfs-ingest`
  - [ ] apply the pending HDFS fixes at the same time (services/FINDINGS.md H2–H7: volume sizes, `Retain`, headless Services, probes); the volumes are recreated anyway
  - [ ] rebuild `/races` and `/lake`: `services/deploy.sh races && services/deploy.sh train` (about 10 minutes)
- [ ] **Failover demo on the cluster**, for the report. During a replay, delete one at a time and show that every lap is still recommended and the output equals a clean replay's:
  - [ ] a Kafka broker
  - [ ] a Cassandra node
  - [ ] a DataNode
  - [ ] the active NameNode (after NameNode HA)
  - [ ] a stream job's driver
  - [ ] a tool that compares two replays' recommendations field for field (done by hand on 2026-12-04), next to `jobs/f1pit/tools/latency.py`
- [ ] **Post-race evaluation (FR7):** recommendations vs the stops teams made (`pit_in` in the Standardized laps), read from Cassandra
  - [ ] share of stops recommended in advance, and how many laps ahead
  - [ ] how often BOX_NOW was ignored, and for how many laps in a row (São Paulo 2024, car 1, laps 26–41)

## Can be cut

- [ ] **Dashboard:** Mathias Yde wires `services/frontend` to `jobs/dashboard`'s API and WebSocket. Don't deploy the frontend before that.
  - [ ] push the `dashboard` image (not in the registry yet) and deploy it with the frontend
- [ ] **Kafka Connect + Hive metastore** (Architecture.md 4.9, 4.10): build them, or cut them and say why in the report. No requirement depends on them; FR7 can read from Cassandra.
- [ ] **Latency p95:** median 1.7 s, p95 2.3 s against the 2 s target (2026-12-04). Give job 0 more executors (6 × 2 cores, one task per partition) and measure again.

## Housekeeping

- [ ] remove the old standalone Spark from the cluster: `kubectl delete -f services/spark/spark.yaml`, then delete the file
- [ ] the root `justfile`'s `apply` runs `kubectl apply --recursive -f services/`, which picks up the frontend's JSON files and the kustomizations; make it call `services/deploy.sh`
- [ ] put a few races with telemetry in HDFS, so a replay doesn't need a copy from a laptop (`services/replay/replay.sh`)
- [ ] clean up the README: about 50 blank lines and a joke line near the top
- [ ] Architecture.md 4.9 still says "GBT regressor" for degradation; it is a linear regression (PROGRESS.md 2026-11-22)
- [ ] Architecture.md: the `f1.session` row sits outside the input topics table
- [ ] `jobs/f1pit/f1pit/race_state.py`: the comment after `DRY_BEFORE_RAIN_MS` ("this much off the stint's median...") belongs to `SLOW_LAP_S`
