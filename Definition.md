# Dataset
https://docs.fastf1.dev/

FastF1 exposes several separate datasets from the official F1 live-timing feed (2018 onwards), which are combined in this project:

| Dataset | Granularity | Relevant content |
|---|---|---|
| Laps (timing) | 1 row per driver per lap, emitted at lap end | `LapTime`, sector times, `TyreLife`, `Compound`, `Stint`, `FreshTyre`, `Position`, `TrackStatus`, `IsAccurate`, `PitInTime`/`PitOutTime` (ground truth for pit stops) |
| Car telemetry | ~4 Hz (240 ms) per car | Speed, RPM, nGear, Throttle, Brake, DRS |
| Position data | ~4.5 Hz (220 ms) per car | X/Y/Z, OnTrack/OffTrack |
| Track status | Event on change | 1 clear, 2 yellow, 4 Safety Car, 5 red, 6/7 Virtual Safety Car |
| Race control messages | Event per message | Flags, penalties, car events, DRS |
| Weather | 1 per minute | Air/track temp, humidity, pressure, rainfall, wind |
| Results / schedule | Per session | Grid, finishing position, status |

Approximate volume: ~600k car + ~650k position samples per race, ~200-250M rows for 2018-2025. Live rate ~175 events/s per race at 1x replay speed.

Known limitations:
- Requires an F1TV Access subscription (FastF1 >= 3.9); data is downloaded once and stored.
- No tyre wear, tyre temperature, tyre pressure or fuel data. Recommendations are learned from observed team behaviour and measurable lap-time degradation, not from a ground-truth "optimal" strategy.
- Car and position data use different time bases; avoid interpolation/integration-based values (per FastF1 docs).
- `IsAccurate` is false for in/out laps and laps under SC/VSC; these must be excluded when modelling degradation.

# Features
Use telemetry data from cars to recommend timing for pitstops. Simulate streaming of the data to continually make a recommendation for whether a pit stop should be performed.

The recommendation combines three approaches:
1. **Degradation model (primary):** regression of lap-time loss vs. tyre age, compound, track and track temperature (fuel-corrected), compared against the measured pit-lane time loss per track, giving a "pit window opens in N laps" estimate.
2. **Imitation classifier:** probability that the driver pits within the next k laps, trained on historical `PitInTime` labels.
3. **Event triggers:** Safety Car / VSC (cheap stop), rainfall (switch to intermediates), and gap-to-car-behind vs. pit loss (traffic on rejoin).

High-rate car telemetry is aggregated into per-lap/per-sector features (e.g. minimum corner speed, traction, lock-ups). Whether these improve over timing-only features is evaluated as an ablation.

# Customer
Could be used for teams as another datapoint to take into consideration during races, to help make decisions about pit stops.

Primary users are race strategists on the pit wall. A well-timed stop (undercut, stopping under SC/VSC) is often worth several positions, so an independent, data-driven second opinion delivered live has direct competitive value.

# Expected Insights
Per driver, updated continuously during the race:
- Pit probability within the next k laps
- Estimated laps until the pit window opens (degradation crossover)
- Current tyre degradation rate compared to the field
- Cheap-stop alert under SC/VSC
- Projected rejoin position and the cars ahead/behind if pitting now
- Suggested next compound

Post-race: comparison of recommendations against what teams actually did.

# Customer Expectations
- Live dashboard updated every lap, one view per driver plus a field overview.
- Push alerts immediately on SC/VSC or rainfall.
- A recommendation must be available before the car reaches pit entry (roughly 10-15 s of decision time).
- Recommendations come with a short explanation (which signal triggered it).

# Functional Requirements
- **FR1** Replay any stored race into the system in timestamp order with a configurable speed factor.
- **FR2** Ingest all FastF1 datasets (laps, car telemetry, position, track status, race control, weather) as separate streams.
- **FR3** Join telemetry, laps, track status and weather per driver and lap.
- **FR4** Produce a recommendation on every completed lap and on every track-status change.
- **FR5** Retrain degradation and pit models in batch from historical seasons.
- **FR6** Present per-driver recommendations and explanations in a UI.
- **FR7** Persist raw data and model outputs so recommendations can be evaluated against actual outcomes.

# Non-Functional Requirements
- **Latency:** recommendation updated <= 2 s after a lap completes; <= 1 s after an SC/VSC event.
- **Throughput:** >= 2,000 events/s (one race at 10x replay), scaling horizontally to multiple concurrent replays.
- **Availability / fault tolerance:** storage and processing tolerate the loss of one node without losing events (replicated storage, checkpointed processing, idempotent writes).
- **Scalability:** data partitioned by session and driver; processing scales by adding workers.
- **Correctness:** event-time processing with watermarks for late data; no future data leaking into features (e.g. `PitInTime` is a label, never an input).
- **Reproducibility:** replaying the same race yields the same recommendations.
- **Model quality:** outperform a baseline (median stint length per compound and track) on recall for "pit within 3 laps" on held-out 2025 races.
