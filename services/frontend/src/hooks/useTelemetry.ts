import { useEffect } from "react";
import { useTelemetryStore } from "@/stores/telemetry";
import type { SensorReading } from "@/types/telemetry";

export function useTelemetry(url: string) {
  useEffect(() => {
    const ws = new WebSocket(url);

    let pending: SensorReading[] = [];
    let frameId = 0;

    function flush() {
      if (pending.length > 0) {
        const batch = pending;
        pending = [];

        useTelemetryStore.getState().updateReadings(batch);
      }

      frameId = requestAnimationFrame(flush);
    }

    ws.onmessage = (event) => {
      try {
        const reading = JSON.parse(event.data) as SensorReading;

        if (
          typeof reading.sensorId === "string" &&
          typeof reading.timestamp === "number" &&
          typeof reading.value === "number"
        ) {
          pending.push(reading);
        }
      } catch (error) {
        console.error("Invalid telemetry message:", error);
      }
    };

    ws.onopen = () => {
      console.log("Telemetry connected");
    };

    ws.onclose = () => {
      console.log("Telemetry disconnected");
    };

    ws.onerror = (error) => {
      console.error("WebSocket error:", error);
    };

    frameId = requestAnimationFrame(flush);

    return () => {
      cancelAnimationFrame(frameId);
      ws.close();
    };
  }, [url]);
}
