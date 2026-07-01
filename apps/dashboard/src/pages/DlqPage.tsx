import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { StatCard } from '../components/StatCard.js';
import { fetchDlqMessages, fetchMetrics } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useSocket } from '../hooks/useSocket.js';

export function DlqPage() {
  const metricsQuery = useAsyncData(fetchMetrics, []);
  const dlqQuery = useAsyncData(() => fetchDlqMessages(100), []);
  const realtime = useSocket();

  const metrics = realtime.metrics ?? metricsQuery.data;
  const loading = metricsQuery.loading && dlqQuery.loading && !metrics;
  const error = metricsQuery.error ?? dlqQuery.error;

  if (loading) return <LoadingSpinner label="Loading dead letter queue…" />;
  if (error && !metrics && !dlqQuery.data) {
    return <ErrorAlert message={error} onRetry={() => void dlqQuery.refresh()} />;
  }

  return (
    <div>
      <PageHeader
        title="Dead Letter Queue"
        description="Messages that exceeded retry limits and require manual intervention."
        actions={
          <button
            type="button"
            onClick={() => void dlqQuery.refresh()}
            className="rounded-lg bg-sky-500/20 px-3 py-2 text-sm font-medium text-sky-100 transition hover:bg-sky-500/30"
          >
            Refresh
          </button>
        }
      />

      <div className="mb-6 grid gap-4 md:grid-cols-3">
        <StatCard
          label="DLQ Depth"
          value={metrics?.queues.dlq_pending ?? dlqQuery.data?.length ?? 0}
          tone={(metrics?.queues.dlq_pending ?? 0) > 0 ? 'danger' : 'success'}
        />
        <StatCard label="Pending Retries" value={metrics?.queues.retry_pending ?? 0} tone="warning" />
        <StatCard label="Partitions Lagging" value={metrics?.lag.partitions_lagging ?? 0} />
      </div>

      <div className="table-shell">
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>Group</th>
              <th>Topic</th>
              <th>Partition</th>
              <th>Offset</th>
              <th>Failure</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {(dlqQuery.data ?? []).map((message) => (
              <tr key={message.id}>
                <td className="font-mono text-xs">{message.id.slice(0, 8)}…</td>
                <td>{message.group_id}</td>
                <td>{message.topic}</td>
                <td>{message.partition_index}</td>
                <td className="font-mono text-xs">{message.original_offset}</td>
                <td className="max-w-xs truncate text-slate-300">{message.failure_reason}</td>
                <td>{message.status}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {(dlqQuery.data ?? []).length === 0 ? (
          <p className="px-4 py-6 text-sm text-slate-400">No pending DLQ messages.</p>
        ) : null}
      </div>
    </div>
  );
}
