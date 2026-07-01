import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

function findEnvFile(startDir: string): string | null {
  let dir = startDir;

  while (true) {
    const candidate = join(dir, '.env');
    if (existsSync(candidate)) {
      return candidate;
    }

    const parent = dirname(dir);
    if (parent === dir) {
      return null;
    }
    dir = parent;
  }
}

/**
 * Loads key/value pairs from the nearest `.env` file walking up from `startDir`.
 * Existing `process.env` values are not overwritten.
 */
export function loadEnvFile(startDir: string = process.cwd()): string | null {
  const envPath = findEnvFile(startDir);
  if (!envPath) {
    return null;
  }

  const content = readFileSync(envPath, 'utf-8');

  for (const rawLine of content.split('\n')) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }

    const separatorIndex = line.indexOf('=');
    if (separatorIndex === -1) {
      continue;
    }

    const key = line.slice(0, separatorIndex).trim();
    let value = line.slice(separatorIndex + 1).trim();

    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }

    if (process.env[key] === undefined) {
      process.env[key] = value;
    }
  }

  return envPath;
}
