import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { StatCard } from '../components/StatCard.js';
import { fetchMetrics } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useSocket } from '../hooks/useSocket.js';

export function RetryQueuePage() {
  const { data, loading, error, refresh } = useAsyncData(fetchMetrics, []);
  const realtime = useSocket();
  const metrics = realtime.metrics ?? data;

  if (loading && !metrics) return <LoadingSpinner label="Loading retry statistics…" />;
  if (error && !metrics) return <ErrorAlert message={error} onRetry={() => void refresh()} />;

  return (
    <div>
      <PageHeader
        title="Retry Queue"
        description="Pending and scheduled retry records awaiting re-delivery."
        actions={
          <button
            type="button"
            onClick={() => void refresh()}
            className="rounded-lg bg-sky-500/20 px-3 py-2 text-sm font-medium text-sky-100 transition hover:bg-sky-500/30"
          >
            Refresh
          </button>
        }
      />

      <div className="grid gap-4 md:grid-cols-3">
        <StatCard
          label="Pending Retries"
          value={metrics?.queues.retry_pending ?? 0}
          tone={(metrics?.queues.retry_pending ?? 0) > 0 ? 'warning' : 'success'}
        />
        <StatCard label="Publish Latency (p99)" value={`${metrics?.latency.publish_ms.p99 ?? 0} ms`} />
        <StatCard label="Messages/sec" value={(metrics?.throughput.messages_per_second ?? 0).toFixed(1)} />
      </div>

      <div className="card mt-6">
        <h2 className="text-lg font-semibold text-white">Retry Operations</h2>
        <p className="mt-2 text-sm text-slate-400">
          Use the API to schedule retries (`POST /api/v1/retry`) and inspect status (`GET /api/v1/retry/status`).
          This dashboard surfaces aggregate retry queue depth from PostgreSQL.
        </p>
      </div>
    </div>
  );
}
