import { useTelemetry } from "@/hooks/useTelemetry";
import type { SensorReading } from "@/hooks/useTelemetry";

interface PrixDashboardProps {
  prix: string;
}

const sensorColors = ["#2563eb", "#dc2626", "#16a34a", "#9333ea", "#ea580c"];

function TelemetryChart({ readings }: { readings: SensorReading[] }) {
  const width = 900;
  const height = 280;
  const padding = { left: 56, right: 20, top: 20, bottom: 36 };
  const plotWidth = width - padding.left - padding.right;
  const plotHeight = height - padding.top - padding.bottom;

  if (readings.length === 0) return null;

  const sensorIds = Array.from(new Set(readings.map((reading) => reading.sensorId)));
  const values = readings.map((reading) => reading.value);
  const rawMin = Math.min(...values);
  const rawMax = Math.max(...values);
  const minValue = rawMin === rawMax ? rawMin - 1 : rawMin;
  const maxValue = rawMin === rawMax ? rawMax + 1 : rawMax;
  const firstTimestamp = Math.min(...readings.map((reading) => reading.timestamp));
  const lastTimestamp = Math.max(...readings.map((reading) => reading.timestamp));
  const timeSpan = Math.max(lastTimestamp - firstTimestamp, 1);

  const x = (timestamp: number) =>
    padding.left + ((timestamp - firstTimestamp) / timeSpan) * plotWidth;
  const y = (value: number) =>
    padding.top + ((maxValue - value) / (maxValue - minValue)) * plotHeight;

  return (
    <div className="overflow-x-auto rounded-lg border border-border p-4">
      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="min-w-[700px]"
        role="img"
        aria-label="Telemetry values over time"
      >
        {[0, 0.25, 0.5, 0.75, 1].map((fraction) => {
          const gridY = padding.top + fraction * plotHeight;
          const gridValue = maxValue - fraction * (maxValue - minValue);
          return (
            <g key={fraction}>
              <line
                x1={padding.left}
                x2={width - padding.right}
                y1={gridY}
                y2={gridY}
                stroke="currentColor"
                opacity="0.12"
              />
              <text
                x={padding.left - 8}
                y={gridY + 4}
                textAnchor="end"
                fontSize="11"
                fill="currentColor"
              >
                {gridValue.toFixed(1)}
              </text>
            </g>
          );
        })}

        {sensorIds.map((sensorId, sensorIndex) => {
          const points = readings
            .filter((reading) => reading.sensorId === sensorId)
            .map((reading) => `${x(reading.timestamp)},${y(reading.value)}`)
            .join(" ");
          return (
            <g key={sensorId}>
              <polyline
                points={points}
                fill="none"
                stroke={sensorColors[sensorIndex % sensorColors.length]}
                strokeWidth="2"
              />
              {readings
                .filter((reading) => reading.sensorId === sensorId)
                .slice(-1)
                .map((reading) => (
                  <circle
                    key={reading.timestamp}
                    cx={x(reading.timestamp)}
                    cy={y(reading.value)}
                    r="4"
                    fill={sensorColors[sensorIndex % sensorColors.length]}
                  />
                ))}
            </g>
          );
        })}

        <text
          x={padding.left}
          y={height - 8}
          fontSize="11"
          fill="currentColor"
        >
          {new Date(firstTimestamp).toLocaleTimeString()}
        </text>
        <text
          x={width - padding.right}
          y={height - 8}
          textAnchor="end"
          fontSize="11"
          fill="currentColor"
        >
          {new Date(lastTimestamp).toLocaleTimeString()}
        </text>
      </svg>
      <div className="flex flex-wrap gap-4 pt-3 text-sm">
        {sensorIds.map((sensorId, sensorIndex) => (
          <span key={sensorId} className="flex items-center gap-2">
            <span
              className="h-2.5 w-2.5 rounded-full"
              style={{ backgroundColor: sensorColors[sensorIndex % sensorColors.length] }}
            />
            {sensorId}
          </span>
        ))}
      </div>
    </div>
  );
}

export function PrixDashboard({ prix }: PrixDashboardProps) {
  const readings = useTelemetry(prix);
  const latestBySensor = Array.from(
    readings
      .reduce((latest, reading) => {
        latest.set(reading.sensorId, reading);
        return latest;
      }, new Map<string, SensorReading>())
      .values(),
  );

  return (
    <main className="mx-auto w-full max-w-5xl px-6 py-10">
      <h1 className="mb-6 text-2xl font-semibold">{prix}</h1>
      {readings.length === 0 ? (
        <p className="text-sm text-muted-foreground">Waiting for telemetry…</p>
      ) : (
        <div className="space-y-6">
          <TelemetryChart readings={readings} />
          <div className="overflow-hidden rounded-lg border border-border">
            <div className="grid grid-cols-3 gap-4 bg-muted px-4 py-3 text-sm font-medium">
              <span>Sensor</span>
              <span>Value</span>
              <span>Last updated</span>
            </div>
            {latestBySensor.map((reading) => (
              <div
                key={reading.sensorId}
                className="grid grid-cols-3 gap-4 border-t border-border px-4 py-3 text-sm"
              >
                <span>{reading.sensorId}</span>
                <span>{reading.value}</span>
                <time dateTime={new Date(reading.timestamp).toISOString()}>
                  {new Date(reading.timestamp).toLocaleTimeString()}
                </time>
              </div>
            ))}
          </div>
        </div>
      )}
    </main>
  );
}
