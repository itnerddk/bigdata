import { useEffect, useState } from "react";

export type PitAction = "BOX_NOW" | "WINDOW_OPEN" | "STAY_OUT";
export type ConnectionStatus = "connecting" | "live" | "reconnecting" | "idle";

export interface Replay {
  replay_id: string;
  session_id: string;
  first_seen: number;
}

export interface Recommendation {
  replay_id: string;
  driver: string;
  ts: number;
  trigger: string;
  session_id: string;
  lap_number: number;
  refined: boolean;
  action: PitAction;
  pit_prob_k: number;
  laps_to_window: number | null;
  degradation_s_per_lap: number | null;
  degradation_vs_field: number | null;
  rejoin_position: number | null;
  rejoin_car_ahead: string | null;
  rejoin_car_behind: string | null;
  suggested_compound: string | null;
  reason: string;
  model_version: string;
}

export interface Alert {
  replay_id: string;
  ts: number;
  type: string;
  session_id: string;
  drivers_affected: string[] | null;
  message: string;
}

type LiveMessage =
  | { type: "recommendation"; data: Recommendation }
  | { type: "alert"; data: Alert };

const DRIVERS: Record<string, { tla: string; name: string; bg: string; fg: string; text: string }> = {
  "1": { tla: "VER", name: "Max Verstappen", bg: "#3671C6", fg: "#fff", text: "#1e4fa0" },
  "2": { tla: "SAR", name: "Logan Sargeant", bg: "#1868DB", fg: "#fff", text: "#124ca6" },
  "3": { tla: "RIC", name: "Daniel Ricciardo", bg: "#6692FF", fg: "#fff", text: "#345cd0" },
  "4": { tla: "NOR", name: "Lando Norris", bg: "#FF8000", fg: "#fff", text: "#b85600" },
  "10": { tla: "GAS", name: "Pierre Gasly", bg: "#0093CC", fg: "#fff", text: "#006c99" },
  "11": { tla: "PER", name: "Sergio Perez", bg: "#3671C6", fg: "#fff", text: "#1e4fa0" },
  "12": { tla: "ANT", name: "Kimi Antonelli", bg: "#27F4D2", fg: "#0b0d10", text: "#0f766e" },
  "14": { tla: "ALO", name: "Fernando Alonso", bg: "#229971", fg: "#fff", text: "#166f52" },
  "16": { tla: "LEC", name: "Charles Leclerc", bg: "#E8002D", fg: "#fff", text: "#b80023" },
  "18": { tla: "STR", name: "Lance Stroll", bg: "#229971", fg: "#fff", text: "#166f52" },
  "20": { tla: "MAG", name: "Kevin Magnussen", bg: "#9CA3AF", fg: "#0b0d10", text: "#374151" },
  "22": { tla: "TSU", name: "Yuki Tsunoda", bg: "#6692FF", fg: "#fff", text: "#345cd0" },
  "23": { tla: "ALB", name: "Alexander Albon", bg: "#1868DB", fg: "#fff", text: "#124ca6" },
  "24": { tla: "ZHO", name: "Zhou Guanyu", bg: "#52E252", fg: "#0b0d10", text: "#15803d" },
  "27": { tla: "HUL", name: "Nico Hulkenberg", bg: "#9CA3AF", fg: "#0b0d10", text: "#374151" },
  "30": { tla: "LAW", name: "Liam Lawson", bg: "#6692FF", fg: "#fff", text: "#345cd0" },
  "31": { tla: "OCO", name: "Esteban Ocon", bg: "#0093CC", fg: "#fff", text: "#006c99" },
  "43": { tla: "COL", name: "Franco Colapinto", bg: "#1868DB", fg: "#fff", text: "#124ca6" },
  "44": { tla: "HAM", name: "Lewis Hamilton", bg: "#27F4D2", fg: "#0b0d10", text: "#0f766e" },
  "50": { tla: "BEA", name: "Oliver Bearman", bg: "#9CA3AF", fg: "#0b0d10", text: "#374151" },
  "55": { tla: "SAI", name: "Carlos Sainz", bg: "#E8002D", fg: "#fff", text: "#b80023" },
  "63": { tla: "RUS", name: "George Russell", bg: "#27F4D2", fg: "#0b0d10", text: "#0f766e" },
  "77": { tla: "BOT", name: "Valtteri Bottas", bg: "#52E252", fg: "#0b0d10", text: "#15803d" },
  "81": { tla: "PIA", name: "Oscar Piastri", bg: "#FF8000", fg: "#fff", text: "#b85600" },
  "87": { tla: "BEA", name: "Oliver Bearman", bg: "#9CA3AF", fg: "#0b0d10", text: "#374151" },
};

const RACES: Record<string, string> = {
  "2024_06": "Miami GP",
  "2024_08": "Monaco GP",
  "2024_12": "British GP",
  "2024_16": "Italian GP",
  "2024_21": "São Paulo GP",
  "2024_22": "Las Vegas GP",
  "2024_24": "Abu Dhabi GP",
  "2025_06": "Miami GP",
  "2025_12": "British GP",
  "2025_21": "São Paulo GP",
};

const COMPOUNDS: Record<string, { letter: string; color: string; name: string }> = {
  SOFT: { letter: "S", color: "#ef4444", name: "Soft" },
  MEDIUM: { letter: "M", color: "#facc15", name: "Medium" },
  HARD: { letter: "H", color: "#e5e7eb", name: "Hard" },
  INTERMEDIATE: { letter: "I", color: "#22c55e", name: "Inter" },
  WET: { letter: "W", color: "#3b82f6", name: "Wet" },
};

const TRACK_STATUS: Record<string, { label: string; bg: string; fg: string }> = {
  SC_DEPLOYED: { label: "Safety Car", bg: "#422006", fg: "#facc15" },
  VSC_DEPLOYED: { label: "VSC", bg: "#422006", fg: "#fbbf24" },
  RED_FLAG: { label: "Red Flag", bg: "#450a0a", fg: "#f87171" },
  RAIN_STARTED: { label: "Wet", bg: "#0c2d48", fg: "#38bdf8" },
  PIT_EXIT_CLOSED: { label: "Pit Closed", bg: "#431407", fg: "#fb923c" },
};

export const driverMeta = (d: string) =>
  DRIVERS[d] ?? { tla: `#${d}`, name: `Car #${d}`, bg: "#4b5563", fg: "#fff", text: "#1f2937" };

export const compoundMeta = (c: string | null | undefined) =>
  COMPOUNDS[(c ?? "").toUpperCase()] ?? { letter: "–", color: "#6b7280", name: "Unknown" };

export const trackStatus = (alertType: string | undefined) =>
  (alertType && TRACK_STATUS[alertType]) || { label: "Track Clear", bg: "#14331f", fg: "#4ade80" };

export function formatRaceTitle(sessionId: string): string {
  const [year, round] = sessionId.split("_");
  if (year && round) {
    const key = `${year}_${round.padStart(2, "0")}`;
    return RACES[key] ? `${RACES[key]} ${year}` : `Round ${Number(round)} · ${year}`;
  }
  return sessionId;
}

export const formatClock = (ms: number) =>
  Number.isFinite(ms) ? new Date(ms).toISOString().slice(11, 19) : "--:--:--";

function isNewer(a: Recommendation, b: Recommendation | undefined) {
  return !b || a.ts > b.ts || (a.ts === b.ts && a.refined && !b.refined);
}

async function getJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return (await res.json()) as T;
}

export function useReplays() {
  const [replays, setReplays] = useState<Replay[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        const list = await getJson<Replay[]>("/api/replays");
        if (!active) return;
        setReplays(list);
        setError(null);
      } catch {
        if (active) setError("Cannot reach backend (/api/replays)");
      }
    };
    void load();
    const timer = window.setInterval(() => void load(), 10_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  return { replays, error };
}

export function useReplayStream(replayId: string | null) {
  const [state, setState] = useState<{
    replayId: string | null;
    latest: Record<string, Recommendation>;
    alerts: Alert[];
    status: ConnectionStatus;
  }>({ replayId: null, latest: {}, alerts: [], status: "idle" });

  useEffect(() => {
    if (!replayId) return;
    let cancelled = false;
    let ws: WebSocket | null = null;
    let retry: number | null = null;
    const controller = new AbortController();

    const connect = () => {
      if (cancelled) return;
      const scheme = window.location.protocol === "https:" ? "wss" : "ws";
      const socket = new WebSocket(`${scheme}://${window.location.host}/ws/${encodeURIComponent(replayId)}`);
      ws = socket;

      socket.onopen = () => {
        if (cancelled || ws !== socket) return;
        setState((s) =>
          s.replayId === replayId
            ? { ...s, status: "live" }
            : { replayId, latest: {}, alerts: [], status: "live" },
        );
      };

      socket.onmessage = (event) => {
        if (cancelled) return;
        const msg = JSON.parse(event.data as string) as LiveMessage;
        if (msg.type === "alert") {
          setState((s) => {
            const base = s.replayId === replayId ? s.alerts : [];
            const next = [msg.data, ...base.filter((a) => !(a.ts === msg.data.ts && a.type === msg.data.type))].slice(0, 50);
            return { ...s, replayId, alerts: next };
          });
        } else if (msg.type === "recommendation") {
          setState((s) => {
            const base = s.replayId === replayId ? s.latest : {};
            if (!isNewer(msg.data, base[msg.data.driver])) return s;
            return { ...s, replayId, latest: { ...base, [msg.data.driver]: msg.data } };
          });
        }
      };

      socket.onclose = () => {
        if (cancelled || ws !== socket) return;
        setState((s) => ({ ...s, replayId, status: "reconnecting" }));
        retry = window.setTimeout(connect, 2000);
      };
      socket.onerror = () => socket.close();
    };

    connect();
    void getJson<{ latest: Recommendation[]; alerts: Alert[] }>(
      `/api/replays/${encodeURIComponent(replayId)}`,
      controller.signal,
    )
      .then((snap) => {
        if (cancelled) return;
        setState((s) => {
          const merged = s.replayId === replayId ? { ...s.latest } : {};
          for (const rec of snap.latest) if (isNewer(rec, merged[rec.driver])) merged[rec.driver] = rec;
          const prevAlerts = s.replayId === replayId ? s.alerts : [];
          const seen = new Set(prevAlerts.map((a) => `${a.ts}:${a.type}`));
          const alerts = [...prevAlerts, ...snap.alerts.filter((a) => !seen.has(`${a.ts}:${a.type}`))]
            .sort((a, b) => b.ts - a.ts)
            .slice(0, 50);
          return { ...s, replayId, latest: merged, alerts };
        });
      })
      .catch(() => {});

    return () => {
      cancelled = true;
      controller.abort();
      if (retry !== null) window.clearTimeout(retry);
      ws?.close();
    };
  }, [replayId]);

  const active =
    state.replayId === replayId
      ? state
      : {
          latest: {} as Record<string, Recommendation>,
          alerts: [] as Alert[],
          status: "idle" as ConnectionStatus,
        };
  return { latest: active.latest, alerts: active.alerts, status: replayId ? active.status : "idle" };
}

export function useDriverHistory(replayId: string | null, driver: string | null, latestTs?: number) {
  const [data, setData] = useState<{ key: string; rows: Recommendation[] } | null>(null);
  const key = replayId && driver ? `${replayId}:${driver}` : null;

  useEffect(() => {
    if (!replayId || !driver) return;
    const controller = new AbortController();
    void getJson<Recommendation[]>(
      `/api/replays/${encodeURIComponent(replayId)}/drivers/${encodeURIComponent(driver)}`,
      controller.signal,
    )
      .then((rows) => {
        if (!controller.signal.aborted) setData({ key: `${replayId}:${driver}`, rows });
      })
      .catch(() => {});
    return () => controller.abort();
  }, [replayId, driver, latestTs]);

  return key && data?.key === key ? data.rows : [];
}
