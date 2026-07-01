import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { fetchConsumerMetrics } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';

export function ConsumerGroupsPage() {
  const { data, loading, error, refresh } = useAsyncData(fetchConsumerMetrics, []);

  return (
    <div>
      <PageHeader
        title="Consumer Groups"
        description="Group membership, partition assignments, and lag across all active consumer groups."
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

      {loading ? <LoadingSpinner /> : null}
      {error ? <ErrorAlert message={error} onRetry={() => void refresh()} /> : null}

      {!loading && !error ? (
        <div className="table-shell">
          <table>
            <thead>
              <tr>
                <th>Group</th>
                <th>Active Members</th>
                <th>Total Members</th>
                <th>Assigned Partitions</th>
                <th>Total Lag</th>
                <th>Lagging Partitions</th>
              </tr>
            </thead>
            <tbody>
              {(data ?? []).map((group) => (
                <tr key={group.group_id}>
                  <td className="font-medium text-white">{group.group_slug}</td>
                  <td>{group.active_members}</td>
                  <td>{group.total_members}</td>
                  <td>{group.assigned_partitions}</td>
                  <td className="font-mono text-xs text-amber-200">{group.total_lag}</td>
                  <td>{group.partitions_lagging}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {(data ?? []).length === 0 ? (
            <p className="px-4 py-6 text-sm text-slate-400">No active consumer groups found.</p>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}
