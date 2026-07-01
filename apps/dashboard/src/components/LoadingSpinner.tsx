export function LoadingSpinner({ label = 'Loading…' }: { label?: string }) {
  return (
    <div className="flex items-center gap-3 rounded-xl border border-surface-border bg-surface-raised/60 px-4 py-6 text-slate-300">
      <span className="inline-block h-5 w-5 animate-spin rounded-full border-2 border-sky-400 border-t-transparent" />
      <span>{label}</span>
    </div>
  );
}
