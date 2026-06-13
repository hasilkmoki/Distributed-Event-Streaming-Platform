import { randomUUID } from 'node:crypto';
import pino, { type Logger } from 'pino';

export interface LoggerOptions {
  serviceName: string;
  level: string;
  nodeEnv: string;
}

export function createLogger(options: LoggerOptions): Logger {
  const isDev = options.nodeEnv === 'development';

  return pino({
    level: options.level,
    base: { service: options.serviceName },
    ...(isDev && {
      transport: {
        target: 'pino-pretty',
        options: { colorize: true, translateTime: 'SYS:standard' },
      },
    }),
  });
}

export function generateRequestId(): string {
  return randomUUID();
}

export type { Logger };
