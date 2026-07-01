import type { LiveStreamEvent } from '../types/index.js';

interface LiveEventStreamProps {
  events: LiveStreamEvent[];
  connected: boolean;
}

export function LiveEventStream({ events, connected }: LiveEventStreamProps) {
  return (
    <div className="card flex h-[420px] flex-col">
      <div className="mb-4 flex items-center justify-between">
        <div>
          <h2 className="text-lg font-semibold text-white">Live Event Stream</h2>
          <p className="text-sm text-slate-400">Real-time publish, offset, and metrics events</p>
        </div>
        <span
          className={`inline-flex items-center gap-2 rounded-full px-3 py-1 text-xs font-medium ${
            connected
              ? 'bg-emerald-500/15 text-emerald-300'
              : 'bg-slate-700/60 text-slate-300'
          }`}
        >
          <span
            className={`h-2 w-2 rounded-full ${connected ? 'bg-emerald-400 animate-pulse' : 'bg-slate-400'}`}
          />
          {connected ? 'Connected' : 'Disconnected'}
        </span>
      </div>

      <div className="flex-1 overflow-y-auto rounded-lg border border-surface-border bg-slate-950/50 p-3 font-mono text-xs">
        {events.length === 0 ? (
          <p className="text-slate-500">Waiting for events…</p>
        ) : (
          events.map((event, index) => (
            <div key={`${event.timestamp}-${index}`} className="mb-3 border-b border-surface-border/40 pb-3 last:mb-0 last:border-0 last:pb-0">
              <div className="flex items-center justify-between text-slate-400">
                <span className="text-sky-300">{event.type}</span>
                <span>{new Date(event.timestamp).toLocaleTimeString()}</span>
              </div>
              <pre className="mt-2 whitespace-pre-wrap break-all text-slate-300">
                {JSON.stringify(event.payload, null, 2)}
              </pre>
            </div>
          ))
        )}
      </div>
    </div>
  );
}
