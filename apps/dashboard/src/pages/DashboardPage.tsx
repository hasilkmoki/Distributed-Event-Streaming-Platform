import { ErrorAlert } from '../components/ErrorAlert.js';
import { LiveEventStream } from '../components/LiveEventStream.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { StatCard } from '../components/StatCard.js';
import { StatusBadge } from '../components/StatusBadge.js';
import { fetchMetrics, fetchSystemStatus } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useSocket } from '../hooks/useSocket.js';

function formatUptime(seconds: number): string {
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  return `${hours}h ${minutes}m`;
}

export function DashboardPage() {
  const metricsQuery = useAsyncData(fetchMetrics, []);
  const statusQuery = useAsyncData(fetchSystemStatus, []);
  const realtime = useSocket();

  const metrics = realtime.metrics ?? metricsQuery.data;
  const status = realtime.status ?? statusQuery.data;
  const loading = metricsQuery.loading && statusQuery.loading && !metrics;
  const error = metricsQuery.error ?? statusQuery.error;

  if (loading) return <LoadingSpinner label="Loading platform metrics…" />;
  if (error && !metrics) return <ErrorAlert message={error} onRetry={() => void metricsQuery.refresh()} />;

  return (
    <div>
      <PageHeader
        title="Dashboard"
        description="Platform throughput, queue depth, consumer lag, and live operational events."
        actions={status ? <StatusBadge status={status.status} /> : null}
      />

      <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-4">
        <StatCard
          label="Throughput"
          value={metrics ? `${metrics.throughput.messages_per_second.toFixed(1)}/s` : '—'}
          hint={`Published ${metrics?.throughput.messages_published_total ?? 0} · Consumed ${metrics?.throughput.messages_consumed_total ?? 0}`}
        />
        <StatCard
          label="Consumer Lag"
          value={metrics?.lag.total_lag ?? status?.lag.total_lag ?? '0'}
          hint={`${metrics?.lag.partitions_lagging ?? status?.lag.partitions_lagging ?? 0} partitions lagging`}
          tone={(metrics?.lag.partitions_lagging ?? 0) > 0 ? 'warning' : 'success'}
        />
        <StatCard
          label="Queue Depth"
          value={(metrics?.queues.retry_pending ?? 0) + (metrics?.queues.dlq_pending ?? 0)}
          hint={`Retry ${metrics?.queues.retry_pending ?? 0} · DLQ ${metrics?.queues.dlq_pending ?? 0}`}
          tone={(metrics?.queues.dlq_pending ?? 0) > 0 ? 'danger' : 'default'}
        />
        <StatCard
          label="System Uptime"
          value={status ? formatUptime(status.uptime_seconds) : '—'}
          hint={status ? `Started ${new Date(status.started_at).toLocaleString()}` : undefined}
        />
      </div>

      <div className="mt-6 grid gap-4 xl:grid-cols-3">
        <div className="grid gap-4 xl:col-span-1">
          <StatCard label="Active Topics" value={metrics?.entities.active_topics ?? 0} />
          <StatCard label="Consumer Groups" value={metrics?.entities.active_consumer_groups ?? 0} />
          <StatCard label="Active Consumers" value={metrics?.entities.active_consumers ?? 0} />
          <StatCard
            label="API Latency (p99)"
            value={`${metrics?.latency.api_response_ms.p99 ?? 0} ms`}
            hint={`Avg ${metrics?.latency.api_response_ms.avg ?? 0} ms`}
          />
        </div>
        <div className="xl:col-span-2">
          <LiveEventStream events={realtime.events} connected={realtime.connected} />
        </div>
      </div>
    </div>
  );
}
