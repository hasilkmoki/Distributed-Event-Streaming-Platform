export interface PaginationOptions {
  limit: number;
  cursor?: string;
  maxLimit?: number;
}

export interface PaginatedResult<T> {
  items: T[];
  nextCursor: string | null;
  hasMore: boolean;
}

export function normalizeLimit(limit: number, maxLimit = 200): number {
  return Math.min(Math.max(limit, 1), maxLimit);
}

export function paginateRows<T>(
  rows: T[],
  limit: number,
  getCursor: (item: T) => string,
): PaginatedResult<T> {
  const normalizedLimit = normalizeLimit(limit);
  const hasMore = rows.length > normalizedLimit;
  const items = hasMore ? rows.slice(0, normalizedLimit) : rows;
  const nextCursor = hasMore && items.length > 0 ? getCursor(items[items.length - 1]!) : null;

  return { items, nextCursor, hasMore };
}
