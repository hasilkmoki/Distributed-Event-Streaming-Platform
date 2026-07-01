import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { StatCard } from '../components/StatCard.js';
import { StatusBadge } from '../components/StatusBadge.js';
import { fetchHealth, fetchSystemStatus } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useSocket } from '../hooks/useSocket.js';

export function SystemHealthPage() {
  const healthQuery = useAsyncData(fetchHealth, []);
  const statusQuery = useAsyncData(fetchSystemStatus, []);
  const realtime = useSocket();

  const status = realtime.status ?? statusQuery.data;
  const loading = healthQuery.loading && statusQuery.loading && !status;
  const error = healthQuery.error ?? statusQuery.error;

  if (loading) return <LoadingSpinner label="Loading system health…" />;
  if (error && !status) return <ErrorAlert message={error} onRetry={() => void statusQuery.refresh()} />;

  return (
    <div>
      <PageHeader
        title="System Health"
        description="PostgreSQL, Redis, API, and WebSocket service health with latency probes."
        actions={status ? <StatusBadge status={status.status} /> : null}
      />

      <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-4">
        <StatCard
          label="PostgreSQL"
          value={status?.postgres.healthy ? 'Healthy' : 'Unhealthy'}
          hint={`Latency ${status?.postgres.latency_ms ?? 0} ms`}
          tone={status?.postgres.healthy ? 'success' : 'danger'}
        />
        <StatCard
          label="Redis"
          value={status?.redis.healthy ? 'Healthy' : 'Unhealthy'}
          hint={`Latency ${status?.redis.latency_ms ?? 0} ms`}
          tone={status?.redis.healthy ? 'success' : 'danger'}
        />
        <StatCard
          label="API Service"
          value={status?.services.api ?? 'unknown'}
          tone={status?.services.api === 'up' ? 'success' : 'danger'}
        />
        <StatCard
          label="WebSocket"
          value={status?.services.websocket ?? 'unknown'}
          tone={status?.services.websocket === 'up' ? 'success' : 'warning'}
        />
      </div>

      <div className="card mt-6">
        <h2 className="text-lg font-semibold text-white">Health Check Snapshot</h2>
        <pre className="mt-4 overflow-x-auto rounded-lg bg-slate-950/60 p-4 font-mono text-xs text-slate-300">
          {JSON.stringify(healthQuery.data ?? status, null, 2)}
        </pre>
      </div>
    </div>
  );
}
