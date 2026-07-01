import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { StatCard } from '../components/StatCard.js';
import { fetchConsumerMetrics, fetchMetrics } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';
import { useSocket } from '../hooks/useSocket.js';

export function ConsumersPage() {
  const metricsQuery = useAsyncData(fetchMetrics, []);
  const groupsQuery = useAsyncData(fetchConsumerMetrics, []);
  const realtime = useSocket();

  const metrics = realtime.metrics ?? metricsQuery.data;
  const loading = metricsQuery.loading && groupsQuery.loading && !metrics;
  const error = metricsQuery.error ?? groupsQuery.error;

  if (loading) return <LoadingSpinner label="Loading consumer metrics…" />;
  if (error && !metrics) {
    return <ErrorAlert message={error} onRetry={() => void metricsQuery.refresh()} />;
  }

  return (
    <div>
      <PageHeader
        title="Consumers"
        description="Active consumer sessions and per-group membership distribution."
      />

      <div className="mb-6 grid gap-4 md:grid-cols-3">
        <StatCard label="Active Consumers" value={metrics?.entities.active_consumers ?? 0} tone="success" />
        <StatCard label="Consumer Groups" value={metrics?.entities.active_consumer_groups ?? 0} />
        <StatCard
          label="Consume Latency (p99)"
          value={`${metrics?.latency.consume_ms.p99 ?? 0} ms`}
          hint={`Avg ${metrics?.latency.consume_ms.avg ?? 0} ms`}
        />
      </div>

      <div className="table-shell">
        <table>
          <thead>
            <tr>
              <th>Group</th>
              <th>Active Members</th>
              <th>Assigned Partitions</th>
              <th>Lag</th>
            </tr>
          </thead>
          <tbody>
            {(groupsQuery.data ?? []).map((group) => (
              <tr key={group.group_id}>
                <td className="font-medium text-white">{group.group_slug}</td>
                <td>{group.active_members}</td>
                <td>{group.assigned_partitions}</td>
                <td className="font-mono text-xs">{group.total_lag}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
