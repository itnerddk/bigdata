import { useEffect, useState } from "react";

export interface SensorReading {
  sensorId: string;
  timestamp: number;
  value: number;
}

export function useTelemetry(topic: string) {
  const [readings, setReadings] = useState<SensorReading[]>([]);

  useEffect(() => {
    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(`${protocol}//${window.location.host}/ws`);

    ws.onopen = () => {
      ws.send(JSON.stringify({ type: "subscribe", topic: topic }));
    };

    ws.onmessage = (event) => {
      try {
        const reading: unknown = JSON.parse(event.data);
        if (
          typeof reading === "object" &&
          reading !== null &&
          "sensorId" in reading &&
          typeof reading.sensorId === "string" &&
          "timestamp" in reading &&
          typeof reading.timestamp === "number" &&
          "value" in reading &&
          typeof reading.value === "number"
        ) {
          const sensorReading: SensorReading = {
            sensorId: reading.sensorId,
            timestamp: reading.timestamp,
            value: reading.value,
          };
          setReadings((current) => [
            ...current.filter((item) => item.sensorId !== sensorReading.sensorId),
            sensorReading,
          ]);
        }
      } catch (error) {
        console.error("Invalid telemetry message:", error);
      }
    };

    ws.onerror = (error) => {
      console.error("WebSocket error:", error);
    };

    return () => ws.close();
  }, [topic]);

  return readings;
}
