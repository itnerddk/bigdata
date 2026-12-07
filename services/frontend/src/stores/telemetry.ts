// import { create } from "zustand";
// import type { SensorReading } from "@/types/telemetry";
//
// interface TelemetryState {
//   latest: Record<string, SensorReading>;
//
//   updateReadings: (readings: SensorReading[]) => void;
// }
//
// export const useTelemetryStore = create<TelemetryState>((set) => ({
//   latest: {},
//
//   updateReadings: (readings) => {
//     set((state) => {
//       const latest = { ...state.latest };
//
//       for (const reading of readings) {
//         latest[reading.sensorId] = reading;
//       }
//
//       return { latest };
//     });
//   },
// }));

import { useEffect } from "react";

export function useTelemetryStore(url: string, prix: string) {
  useEffect(() => {
    const ws = new WebSocket(url);

    ws.onopen = () => {
      ws.send(
        JSON.stringify({
          type: "subscribe",
          prix: prix,
        }),
      );
    };

    return () => ws.close();
  }, [url, prix]);
}
