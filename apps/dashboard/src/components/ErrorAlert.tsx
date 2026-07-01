interface ErrorAlertProps {
  message: string;
  onRetry?: () => void;
}

export function ErrorAlert({ message, onRetry }: ErrorAlertProps) {
  return (
    <div className="rounded-xl border border-rose-500/40 bg-rose-950/40 px-4 py-3 text-rose-100">
      <p className="font-medium">Something went wrong</p>
      <p className="mt-1 text-sm text-rose-200/90">{message}</p>
      {onRetry ? (
        <button
          type="button"
          onClick={onRetry}
          className="mt-3 rounded-lg bg-rose-500/20 px-3 py-1.5 text-sm font-medium text-rose-100 transition hover:bg-rose-500/30"
        >
          Retry
        </button>
      ) : null}
    </div>
  );
}
