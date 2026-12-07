import { useTelemetry } from "@/hooks/useTelemetry";

interface PrixDashboardProps {
  prix: string;
}

export function PrixDashboard({ prix }: PrixDashboardProps) {
  const readings = useTelemetry(prix);

  return (
    <main className="mx-auto w-full max-w-5xl px-6 py-10">
      <h1 className="mb-6 text-2xl font-semibold">{prix}</h1>
      {readings.length === 0 ? (
        <p className="text-sm text-muted-foreground">Waiting for telemetry…</p>
      ) : (
        <div className="overflow-hidden rounded-lg border border-border">
          <div className="grid grid-cols-3 gap-4 bg-muted px-4 py-3 text-sm font-medium">
            <span>Sensor</span>
            <span>Value</span>
            <span>Last updated</span>
          </div>
          {readings.map((reading) => (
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
      )}
    </main>
  );
}
