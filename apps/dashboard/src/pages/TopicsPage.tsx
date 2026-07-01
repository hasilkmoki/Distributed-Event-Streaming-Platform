import { ErrorAlert } from '../components/ErrorAlert.js';
import { LoadingSpinner } from '../components/LoadingSpinner.js';
import { PageHeader } from '../components/PageHeader.js';
import { fetchTopicMetrics } from '../api/client.js';
import { useAsyncData } from '../hooks/useAsyncData.js';

export function TopicsPage() {
  const { data, loading, error, refresh } = useAsyncData(fetchTopicMetrics, []);

  return (
    <div>
      <PageHeader
        title="Topics"
        description="Per-topic partition counts, message volume, log end offsets, and aggregate consumer lag."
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
                <th>Topic</th>
                <th>Partitions</th>
                <th>Messages</th>
                <th>Log End Offset</th>
                <th>Consumer Lag</th>
              </tr>
            </thead>
            <tbody>
              {(data ?? []).map((topic) => (
                <tr key={topic.topic_id}>
                  <td className="font-medium text-white">{topic.topic_name}</td>
                  <td>{topic.partition_count}</td>
                  <td>{topic.message_count}</td>
                  <td className="font-mono text-xs">{topic.log_end_offset}</td>
                  <td className="font-mono text-xs text-amber-200">{topic.consumer_lag}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {(data ?? []).length === 0 ? (
            <p className="px-4 py-6 text-sm text-slate-400">No active topics found.</p>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}
