export function getApiUrl(): string {
  return process.env.API_URL ?? 'http://localhost:8080';
}

export function getArg(flag: string, fallback: string): string {
  const index = process.argv.indexOf(flag);
  if (index === -1 || index + 1 >= process.argv.length) return fallback;
  return process.argv[index + 1] ?? fallback;
}

export function getPositiveIntArg(flag: string, fallback: string): number {
  const value = Number(getArg(flag, fallback));
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`Invalid value for ${flag}. Expected a positive number.`);
  }
  return Math.floor(value);
}

export async function ensureTopic(apiUrl: string, name: string): Promise<void> {
  const listResponse = await fetch(`${apiUrl}/api/v1/topics?limit=100`);
  if (!listResponse.ok) {
    throw new Error(`Failed to list topics (${listResponse.status})`);
  }

  const listPayload = (await listResponse.json()) as {
    data: { topics: Array<{ name: string }> };
  };

  if (listPayload.data.topics.some((item) => item.name === name)) {
    return;
  }

  const createResponse = await fetch(`${apiUrl}/api/v1/topics`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, partition_count: 4 }),
  });

  if (!createResponse.ok) {
    const body = await createResponse.text();
    throw new Error(`Failed to create topic (${createResponse.status}): ${body}`);
  }
}

export async function postJson<T>(
  apiUrl: string,
  path: string,
  body: Record<string, unknown>,
  options?: { ignoreStatuses?: number[] },
): Promise<T | null> {
  const response = await fetch(`${apiUrl}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!response.ok) {
    if (options?.ignoreStatuses?.includes(response.status)) {
      return null;
    }
    const text = await response.text();
    throw new Error(`Request failed (${response.status}) for ${path}: ${text}`);
  }

  return response.json() as Promise<T>;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function formatConnectionError(error: unknown, apiUrl: string): string {
  if (
    error instanceof TypeError &&
    error.message.includes('fetch failed') &&
    error.cause instanceof Error &&
    'code' in error.cause &&
    error.cause.code === 'ECONNREFUSED'
  ) {
    return `Cannot connect to API at ${apiUrl}. Start the server with "pnpm dev" or set API_URL.`;
  }
  return error instanceof Error ? error.message : String(error);
}
