import { useState } from "react";
import {
  compoundMeta,
  driverMeta,
  formatClock,
  formatRaceTitle,
  trackStatus,
  useDriverHistory,
  useReplayStream,
  useReplays,
  type PitAction,
} from "@/pitwall";

const PRIORITY: Record<PitAction, number> = { BOX_NOW: 0, WINDOW_OPEN: 1, STAY_OUT: 2 };

const CALL: Record<PitAction, { label: string; short: string; pill: string; text: string; bar: string }> = {
  BOX_NOW: {
    label: "BOX NOW",
    short: "BOX",
    pill: "bg-[#c81e1e] text-white",
    text: "text-red-400",
    bar: "bg-red-500",
  },
  WINDOW_OPEN: {
    label: "WINDOW OPEN",
    short: "WIN",
    pill: "bg-[#b45309] text-white",
    text: "text-amber-300",
    bar: "bg-amber-400",
  },
  STAY_OUT: {
    label: "STAY OUT",
    short: "OUT",
    pill: "bg-[#1a1f29] text-[#9aa3b2]",
    text: "text-muted-foreground",
    bar: "bg-emerald-500",
  },
};

const ALERT_COLOR: Record<string, string> = {
  RED_FLAG: "text-red-400",
  SC_DEPLOYED: "text-yellow-400",
  VSC_DEPLOYED: "text-amber-300",
  RAIN_STARTED: "text-sky-400",
  PIT_EXIT_CLOSED: "text-orange-400",
};

/** MultiViewer-style two-tone F1 driver badge: [ 55 | SAI ] */
function DriverBadge({ driver, size = "md" }: { driver: string; size?: "sm" | "md" | "lg" }) {
  const m = driverMeta(driver);
  const dims =
    size === "lg"
      ? "h-10 w-[104px] text-sm"
      : size === "sm"
        ? "h-6 w-[66px] text-[11px]"
        : "h-7 w-[74px] text-xs";
  const numW = size === "lg" ? "w-9" : size === "sm" ? "w-6" : "w-7";

  return (
    <span
      className={`inline-flex shrink-0 overflow-hidden rounded-[3px] font-bold tracking-tight tabular-nums leading-none ${dims}`}
    >
      <span
        className={`flex items-center justify-center ${numW}`}
        style={{ backgroundColor: m.bg, color: m.fg }}
      >
        {driver}
      </span>
      <span
        className="flex flex-1 items-center justify-center bg-white"
        style={{ color: m.text }}
      >
        {m.tla}
      </span>
    </span>
  );
}

export function App() {
  const { replays, error } = useReplays();
  const [chosenReplay, setChosenReplay] = useState<string | null>(null);
  const [chosenDriver, setChosenDriver] = useState<string | null>(null);

  const replayId =
    chosenReplay && replays.some((r) => r.replay_id === chosenReplay)
      ? chosenReplay
      : (replays[0]?.replay_id ?? null);

  const { latest, alerts, status } = useReplayStream(replayId);

  const drivers = Object.values(latest).sort(
    (a, b) =>
      PRIORITY[a.action] - PRIORITY[b.action] ||
      b.pit_prob_k - a.pit_prob_k ||
      Number(a.driver) - Number(b.driver),
  );

  const activeDriver =
    chosenDriver && latest[chosenDriver] ? chosenDriver : (drivers[0]?.driver ?? null);
  const focus = activeDriver ? latest[activeDriver] : undefined;
  const history = useDriverHistory(replayId, activeDriver, focus?.ts);

  const maxLap = drivers.reduce((m, r) => Math.max(m, r.lap_number), 0);
  const latestTs = drivers.reduce((m, r) => Math.max(m, r.ts), 0);
  const boxCount = drivers.filter((r) => r.action === "BOX_NOW").length;
  const winCount = drivers.filter((r) => r.action === "WINDOW_OPEN").length;
  const track = trackStatus(alerts[0]?.type);

  const recentLaps = history.filter((r) => r.trigger === "lap").slice(0, 8);
  const focusMeta = focus ? driverMeta(focus.driver) : null;
  const tyre = compoundMeta(focus?.suggested_compound);
  const vsField = focus?.degradation_vs_field;
  const vsFieldColor =
    vsField == null
      ? "text-muted-foreground"
      : vsField > 0.015
        ? "text-red-400"
        : vsField < -0.015
          ? "text-emerald-400"
          : "text-foreground";

  return (
    <div className="flex h-screen flex-col overflow-hidden bg-background text-foreground">
      {/* Top broadcast bar */}
      <header className="flex shrink-0 flex-wrap items-center justify-between gap-4 border-b border-border bg-card px-4 py-2.5">
        <div className="flex flex-wrap items-center gap-3.5">
          <select
            aria-label="Race replay"
            value={replayId ?? ""}
            onChange={(e) => {
              setChosenReplay(e.target.value);
              setChosenDriver(null);
            }}
            disabled={replays.length === 0}
            className="cursor-pointer bg-transparent text-sm font-semibold tracking-tight text-foreground outline-none disabled:opacity-50"
          >
            {replays.length === 0 ? (
              <option value="" className="bg-card">
                No replays
              </option>
            ) : (
              replays.map((r) => (
                <option key={r.replay_id} value={r.replay_id} className="bg-card">
                  {formatRaceTitle(r.session_id)}
                </option>
              ))
            )}
          </select>

          <span className="h-4 w-px bg-border" aria-hidden="true" />

          <span className="text-sm font-semibold tabular-nums">Lap {maxLap || "–"}</span>

          <span
            className="rounded-[3px] px-2 py-0.5 text-xs font-bold"
            style={{ backgroundColor: track.bg, color: track.fg }}
          >
            {track.label}
          </span>

          <span className="hidden text-xs text-muted-foreground tabular-nums sm:inline">
            {latestTs ? formatClock(latestTs) : "--:--:--"}
          </span>
        </div>

        <div className="flex items-center gap-4 text-xs tabular-nums">
          <span className="hidden text-muted-foreground sm:inline">
            <strong className={boxCount > 0 ? "text-red-400" : "text-foreground"}>{boxCount}</strong>{" "}
            box ·{" "}
            <strong className={winCount > 0 ? "text-amber-300" : "text-foreground"}>
              {winCount}
            </strong>{" "}
            window
          </span>
          <span className="flex items-center gap-1.5 text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
            <span
              className={`h-2 w-2 rounded-full ${
                status === "live"
                  ? "bg-emerald-400"
                  : status === "idle"
                    ? "bg-zinc-500"
                    : "bg-amber-400"
              }`}
            />
            {status}
          </span>
        </div>
      </header>

      {error && (
        <div className="shrink-0 border-b border-red-900 bg-red-950/60 px-4 py-1.5 text-xs text-red-300">
          {error}
        </div>
      )}

      {/* 2-pane Pit Wall body: Left driver rail + Right focused driver workspace */}
      <div className="grid min-h-0 flex-1 grid-cols-1 lg:grid-cols-[248px_minmax(0,1fr)]">
        {/* Left vertical driver rail */}
        <aside className="flex min-h-0 flex-col border-b border-border bg-[#0e1116] lg:border-r lg:border-b-0">
          <div className="flex shrink-0 items-center justify-between border-b border-border px-3 py-2 text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
            <span>Field</span>
            <span className="tabular-nums">{drivers.length}</span>
          </div>

          <div className="flex flex-row overflow-x-auto lg:flex-1 lg:flex-col lg:overflow-x-hidden lg:overflow-y-auto">
            {drivers.map((r) => {
              const selected = r.driver === activeDriver;
              const meta = driverMeta(r.driver);
              const call = CALL[r.action];
              const pct = Math.round(r.pit_prob_k * 100);

              return (
                <button
                  key={r.driver}
                  type="button"
                  onClick={() => setChosenDriver(r.driver)}
                  style={
                    selected
                      ? { borderLeftColor: meta.bg, borderLeftWidth: 3 }
                      : { borderLeftColor: "transparent", borderLeftWidth: 3 }
                  }
                  className={`flex shrink-0 cursor-pointer items-center justify-between gap-3 border-b border-border/70 px-3 py-2 text-left transition-colors ${
                    selected ? "bg-[#171d28]" : "hover:bg-[#131822]"
                  }`}
                >
                  <DriverBadge driver={r.driver} size="sm" />

                  <span className="flex items-center gap-2.5 text-xs tabular-nums">
                    <span
                      className={`w-8 text-right text-[11px] font-bold tracking-tight ${call.text}`}
                    >
                      {r.action === "STAY_OUT" ? "–" : call.short}
                    </span>
                    <span className="w-8 text-right font-medium text-foreground/85">{pct}%</span>
                  </span>
                </button>
              );
            })}
          </div>
        </aside>

        {/* Right pane: focused driver */}
        <main className="flex min-h-0 flex-1 flex-col overflow-y-auto bg-background">
          {/* Slim Race Control strip — only when alerts exist */}
          {alerts.length > 0 && (
            <div className="flex shrink-0 flex-wrap items-center gap-x-3 gap-y-1 border-b border-border bg-[#12161f] px-6 py-2 text-xs">
              <span className="text-muted-foreground tabular-nums">
                {formatClock(alerts[0].ts)}
              </span>
              <span className={`font-bold uppercase ${ALERT_COLOR[alerts[0].type] ?? ""}`}>
                {alerts[0].type.replaceAll("_", " ")}
              </span>
              <span className="text-foreground/90">{alerts[0].message}</span>
            </div>
          )}

          {!focus || !focusMeta ? (
            <div className="flex flex-1 items-center justify-center p-10 text-xs text-muted-foreground">
              Waiting for live race data…
            </div>
          ) : (
            <div className="flex flex-1 flex-col divide-y divide-border px-6 py-5 lg:px-8">
              {/* Section 1: Driver + Call + Next Tyre */}
              <div className="flex flex-wrap items-center justify-between gap-6 pb-5">
                <div className="flex items-center gap-4">
                  <DriverBadge driver={focus.driver} size="lg" />
                  <div>
                    <h1 className="text-xl font-semibold tracking-tight">{focusMeta.name}</h1>
                    <p className="text-xs text-muted-foreground tabular-nums">
                      Lap {focus.lap_number}
                      {!focus.refined && " · timing only"}
                    </p>
                  </div>
                </div>

                <div className="flex items-center gap-6">
                  <span
                    className={`rounded-[4px] px-4 py-2 text-base font-bold tracking-tight ${CALL[focus.action].pill}`}
                  >
                    {CALL[focus.action].label}
                  </span>

                  <div className="flex items-center gap-3 border-l border-border pl-6">
                    <div className="text-right">
                      <div className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                        Next tyre
                      </div>
                      <div className="text-sm font-semibold">{tyre.name}</div>
                    </div>
                    <span
                      className="flex h-10 w-10 items-center justify-center rounded-full border-[3px] text-sm font-extrabold"
                      style={{ borderColor: tyre.color, color: tyre.color }}
                    >
                      {tyre.letter}
                    </span>
                  </div>
                </div>
              </div>

              {/* Section 2: Flat 4-column telemetry row */}
              <div className="grid grid-cols-2 gap-y-5 py-6 sm:grid-cols-4 sm:divide-x sm:divide-border">
                <div className="sm:pr-6">
                  <div className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                    Pit window
                  </div>
                  <div className="mt-1.5 text-3xl font-semibold tracking-tight tabular-nums">
                    {focus.laps_to_window == null
                      ? "–"
                      : focus.laps_to_window === 0
                        ? "Now"
                        : `${focus.laps_to_window} laps`}
                  </div>
                </div>

                <div className="sm:px-6">
                  <div className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                    Pit chance (3L)
                  </div>
                  <div className="mt-1.5 text-3xl font-semibold tracking-tight tabular-nums">
                    {Math.round(focus.pit_prob_k * 100)}%
                  </div>
                  <div className="mt-2 h-1 w-full max-w-[140px] overflow-hidden rounded-full bg-secondary">
                    <div
                      className={`h-full ${CALL[focus.action].bar}`}
                      style={{ width: `${Math.round(focus.pit_prob_k * 100)}%` }}
                    />
                  </div>
                </div>

                <div className="sm:px-6">
                  <div className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                    Tyre wear
                  </div>
                  <div className="mt-1.5 text-3xl font-semibold tracking-tight tabular-nums">
                    {focus.degradation_s_per_lap != null
                      ? `${focus.degradation_s_per_lap.toFixed(2)}s`
                      : "–"}
                    <span className="ml-1 text-sm font-normal text-muted-foreground">/lap</span>
                  </div>
                </div>

                <div className="sm:pl-6">
                  <div className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                    vs field
                  </div>
                  <div
                    className={`mt-1.5 text-3xl font-semibold tracking-tight tabular-nums ${vsFieldColor}`}
                  >
                    {vsField != null ? `${vsField > 0 ? "+" : ""}${vsField.toFixed(3)}s` : "–"}
                  </div>
                </div>
              </div>

              {/* Section 3: Vertical Rejoin Leaderboard + Recent Lap Log */}
              <div className="grid grid-cols-1 gap-8 pt-6 xl:grid-cols-2">
                {/* Rejoin traffic slice */}
                <div>
                  <div className="mb-3 flex items-baseline justify-between">
                    <h2 className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                      Projected rejoin if pitting now
                    </h2>
                    <span className="text-sm font-semibold tabular-nums">
                      {focus.rejoin_position ? `P${focus.rejoin_position}` : "–"}
                    </span>
                  </div>

                  {focus.rejoin_position ? (
                    <div className="divide-y divide-border border-y border-border">
                      {focus.rejoin_car_ahead && (
                        <div className="flex items-center justify-between px-3 py-2.5 text-xs">
                          <div className="flex items-center gap-3">
                            <span className="w-7 font-semibold text-muted-foreground tabular-nums">
                              P{focus.rejoin_position - 1}
                            </span>
                            <DriverBadge driver={focus.rejoin_car_ahead} size="sm" />
                            <span className="text-muted-foreground">
                              {driverMeta(focus.rejoin_car_ahead).name}
                            </span>
                          </div>
                          <span className="text-[11px] text-muted-foreground">Ahead</span>
                        </div>
                      )}

                      <div
                        className="flex items-center justify-between bg-[#151b26] px-3 py-2.5 text-xs"
                        style={{ borderLeft: `3px solid ${focusMeta.bg}` }}
                      >
                        <div className="flex items-center gap-3">
                          <span className="w-7 font-bold tabular-nums">
                            P{focus.rejoin_position}
                          </span>
                          <DriverBadge driver={focus.driver} size="sm" />
                          <span className="font-semibold">{focusMeta.name}</span>
                        </div>
                        <span className="text-[11px] font-semibold text-foreground">
                          ← Rejoin
                        </span>
                      </div>

                      {focus.rejoin_car_behind && (
                        <div className="flex items-center justify-between px-3 py-2.5 text-xs">
                          <div className="flex items-center gap-3">
                            <span className="w-7 font-semibold text-muted-foreground tabular-nums">
                              P{focus.rejoin_position + 1}
                            </span>
                            <DriverBadge driver={focus.rejoin_car_behind} size="sm" />
                            <span className="text-muted-foreground">
                              {driverMeta(focus.rejoin_car_behind).name}
                            </span>
                          </div>
                          <span className="text-[11px] text-muted-foreground">Behind</span>
                        </div>
                      )}
                    </div>
                  ) : (
                    <p className="text-xs text-muted-foreground">No rejoin projection yet.</p>
                  )}
                </div>

                {/* Recent lap calls log */}
                <div>
                  <div className="mb-3 flex items-baseline justify-between">
                    <h2 className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                      Recent lap calls
                    </h2>
                    <span className="text-[11px] text-muted-foreground tabular-nums">
                      Last {recentLaps.length} laps
                    </span>
                  </div>

                  {recentLaps.length === 0 ? (
                    <p className="text-xs text-muted-foreground">No lap history yet.</p>
                  ) : (
                    <div className="divide-y divide-border border-y border-border text-xs tabular-nums">
                      {recentLaps.map((r) => (
                        <div
                          key={`${r.lap_number}-${r.ts}`}
                          className="grid grid-cols-[64px_110px_56px_1fr] items-center px-3 py-2"
                        >
                          <span className="text-muted-foreground">Lap {r.lap_number}</span>
                          <span className={`font-semibold ${CALL[r.action].text}`}>
                            {CALL[r.action].label}
                          </span>
                          <span className="text-right font-medium">
                            {Math.round(r.pit_prob_k * 100)}%
                          </span>
                          <span className="text-right text-muted-foreground">
                            {r.degradation_s_per_lap != null
                              ? `${r.degradation_s_per_lap.toFixed(2)} s/lap`
                              : "–"}
                          </span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              </div>
            </div>
          )}
        </main>
      </div>
    </div>
  );
}

export default App;
