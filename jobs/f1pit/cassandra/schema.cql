-- Serving store (Architecture.md 4.8). Every write carries a write timestamp derived from the
-- event time (see f1pit/store.py), so an old message that is re-delivered or refined late can
-- never overwrite newer state: Cassandra keeps the value with the highest write timestamp.

CREATE KEYSPACE IF NOT EXISTS f1
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

-- Every recommendation of one driver in one replay, newest first.
-- One row per output identity (trigger + moment): a refinement overwrites its row.
CREATE TABLE IF NOT EXISTS f1.recommendations (
  replay_id text, driver text, ts timestamp, trigger text,
  session_id text, lap_number int, refined boolean, action text, pit_prob_k double,
  laps_to_window int, degradation_s_per_lap double, degradation_vs_field double,
  rejoin_position int, rejoin_car_ahead text, rejoin_car_behind text,
  suggested_compound text, reason text, model_version text,
  PRIMARY KEY ((replay_id, driver), ts, trigger)
) WITH CLUSTERING ORDER BY (ts DESC, trigger ASC);

-- The newest recommendation per driver: the field overview, and the first page load of a
-- client that connects mid-race. Same columns, one row per driver.
CREATE TABLE IF NOT EXISTS f1.latest_by_replay (
  replay_id text, driver text, ts timestamp, trigger text,
  session_id text, lap_number int, refined boolean, action text, pit_prob_k double,
  laps_to_window int, degradation_s_per_lap double, degradation_vs_field double,
  rejoin_position int, rejoin_car_ahead text, rejoin_car_behind text,
  suggested_compound text, reason text, model_version text,
  PRIMARY KEY ((replay_id), driver)
);

CREATE TABLE IF NOT EXISTS f1.alerts (
  replay_id text, ts timestamp, type text,
  session_id text, drivers_affected list<text>, message text,
  PRIMARY KEY ((replay_id), ts, type)
) WITH CLUSTERING ORDER BY (ts DESC, type ASC);

-- Replays the UI can show.
CREATE TABLE IF NOT EXISTS f1.replays (
  replay_id text PRIMARY KEY, session_id text, first_seen timestamp
);
