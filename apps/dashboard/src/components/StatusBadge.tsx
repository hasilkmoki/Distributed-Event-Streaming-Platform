interface StatusBadgeProps {
  status: string;
  healthy?: boolean;
}

export function StatusBadge({ status, healthy }: StatusBadgeProps) {
  const normalized = status.toLowerCase();
  const isHealthy =
    healthy ??
    ['operational', 'healthy', 'up', 'active'].some((token) => normalized.includes(token));

  return (
    <span
      className={`inline-flex items-center rounded-full px-2.5 py-1 text-xs font-semibold uppercase tracking-wide ${
        isHealthy
          ? 'bg-emerald-500/15 text-emerald-300 ring-1 ring-emerald-500/30'
          : normalized.includes('degraded')
            ? 'bg-amber-500/15 text-amber-300 ring-1 ring-amber-500/30'
            : 'bg-rose-500/15 text-rose-300 ring-1 ring-rose-500/30'
      }`}
    >
      {status}
    </span>
  );
}
