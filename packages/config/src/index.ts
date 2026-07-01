import { z } from 'zod';
import { loadEnvFile } from './load-env-file.js';

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace']).default('info'),
  SERVICE_NAME: z.string().default('streamforge-api'),
  PORT: z.coerce.number().int().min(1).max(65535).default(8080),
  HOST: z.string().default('0.0.0.0'),
  DATABASE_URL: z.string().min(1),
  PG_POOL_MAX: z.coerce.number().int().min(1).default(20),
  PG_POOL_MIN: z.coerce.number().int().min(0).default(2),
  PG_STATEMENT_TIMEOUT_MS: z.coerce.number().int().min(0).default(30_000),
  REDIS_URL: z.string().min(1),
  REDIS_KEY_PREFIX: z.string().default('streamforge:'),
  REDIS_CONNECT_TIMEOUT_MS: z.coerce.number().int().min(1000).default(5000),
  REDIS_COMMAND_TIMEOUT_MS: z.coerce.number().int().min(1000).default(10000),
  REDIS_MAX_RETRIES: z.coerce.number().int().min(1).max(20).default(3),
  BROKER_ID: z.string().default('broker-1'),
  CORS_ORIGIN: z.string().default('http://localhost:5173'),
  METRICS_BROADCAST_INTERVAL_MS: z.coerce.number().int().min(1000).default(5000),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  if (!env.DATABASE_URL) {
    loadEnvFile();
  }

  const result = envSchema.safeParse(process.env);
  if (!result.success) {
    const formatted = result.error.issues
      .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
      .join('; ');
    throw new Error(`Invalid configuration: ${formatted}`);
  }
  return result.data;
}

export { loadEnvFile } from './load-env-file.js';
